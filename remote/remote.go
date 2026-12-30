// Package remote stores repositories in a cloud, through the storage interface
// of rclone.
package remote

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // what Jotta knows an object by
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	// One by one, because each cloud makes the program larger.
	_ "github.com/rclone/rclone/backend/jottacloud"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/lib/oauthutil"

	_ "github.com/kradalby/tsrestic/remote/early"
)

// ErrUnavailable means that the login or the network failed. The next call
// tries again.
var ErrUnavailable = errors.New("remote is not available")

// Visit gets the name, the size and the time of arrival of an object.
type Visit = func(name string, size int64, at time.Time) error

// Setup points rclone, which has one configuration per process, to its file.
// loginTokenFiles has a file with a personal login token of Jotta for each
// section that shall log in with one. Call it once, before Open.
func Setup(configPath string, loginTokenFiles map[string]string, log *slog.Logger) error {
	file, err := filepath.EvalSymlinks(configPath)
	if errors.Is(err, os.ErrNotExist) && len(loginTokenFiles) > 0 {
		// The first login makes it.
		file, err = configPath, nil
	}

	if err != nil {
		return fmt.Errorf("rclone configuration: %w", err)
	}

	// rclone only logs that it could not save a renewed login, and the one in
	// the file is then worth nothing.
	probe, err := os.CreateTemp(filepath.Dir(file), "tsrestic-")
	if err != nil {
		return fmt.Errorf("rclone has to save its login: %w", err)
	}

	if err := errors.Join(probe.Close(), os.Remove(probe.Name())); err != nil {
		return fmt.Errorf("rclone has to save its login: %w", err)
	}

	fs.SetLogger(log.Handler())
	// Nobody is there to type one.
	fs.GetConfig(context.Background()).AskPassword = false

	if err := config.SetConfigPath(file); err != nil {
		return fmt.Errorf("rclone configuration: %w", err)
	}

	// Does nothing before there is a path.
	configfile.Install()

	// rclone loads it by itself, but ends the process if it cannot.
	if err := config.Data().Load(); err != nil && !errors.Is(err, config.ErrorConfigFileNotFound) {
		return fmt.Errorf("rclone configuration: %w", err)
	}

	loginsMu.Lock()
	defer loginsMu.Unlock()

	for section, path := range loginTokenFiles {
		token, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("login token of %s: %w", section, err)
		}

		switch typ, _ := config.FileGetValue(section, "type"); typ {
		case "":
			config.FileSetValue(section, "type", jotta)
		case jotta:
		default:
			return fmt.Errorf("login token of %s: only %s has them, not %s", section, jotta, typ)
		}

		logins[section] = &login{section: section, token: strings.TrimSpace(string(token))}
	}

	return nil
}

// jotta is the type of a section for Jottacloud.
const jotta = "jottacloud"

// login is a section of rclone's configuration.
type login struct {
	section string
	// token is a personal login token of Jotta, which works once. Without one
	// the section has to have a login already.
	token string
	// refused is the answer to token, if asking again is of no use.
	refused error

	mu sync.Mutex
	// last is the attempt that runs or that went well.
	last *attempt
}

// attempt is one login. fs and err are there once done is closed.
type attempt struct {
	done chan struct{}
	fs   fs.Fs
	err  error
}

// loginTime ends a login that stalls, or no other could begin.
var loginTime = 2 * time.Minute

// logins has one per section for the whole process: each Fs renews the token
// for itself, and Jotta ends a login whose tokens diverge.
var (
	loginsMu sync.Mutex
	logins   = map[string]*login{}
)

// open returns the Fs, and logs in if nobody has yet. Not done at start, where
// a cloud that is away would stop the repositories on disk too.
func (l *login) open(ctx context.Context) (fs.Fs, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	l.mu.Lock()

	a := l.last
	if a == nil {
		a = &attempt{done: make(chan struct{})}
		l.last = a

		go l.try(context.WithoutCancel(ctx), a)
	}

	l.mu.Unlock()

	select {
	case <-a.done:
		return a.fs, a.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, ctx.Err())
	}
}

// try is on its own, because a client that hangs up must not cut off the answer
// to a login token.
func (l *login) try(ctx context.Context, a *attempt) {
	defer close(a.done)

	// No deadline: the Fs keeps the context to renew its token.
	ctx, cancel := context.WithCancel(ctx)
	stalls := time.AfterFunc(loginTime, cancel)

	a.fs, a.err = l.connect(ctx)
	if !stalls.Stop() && a.err == nil {
		a.err = fmt.Errorf("%w: the login took too long", ErrUnavailable)
	}

	if a.err != nil {
		cancel()

		l.mu.Lock()
		l.last = nil
		l.mu.Unlock()
	}
}

func (l *login) connect(ctx context.Context) (fs.Fs, error) {
	if err := l.exchange(ctx); err != nil {
		// Only a refused token is worth the old login: its Fs stays, also once Jotta ends
		// that login. After another failure the next request tries again.
		if old, _ := config.FileGetValue(l.section, config.ConfigToken); old == "" || l.refused == nil {
			return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}

		fs.Errorf(l.section, "keeping the login of before: %v", err)
	}

	f, err := fs.NewFs(ctx, l.section+":")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	return f, nil
}

// exchangedKey is the key in a section for the hash of the login token that its
// login came from. A token with another hash is new.
const exchangedKey = "tsrestic_login_token_sha256"

// refusedRE finds the answer to a token that is spent or wrong. rclone gives it
// as text only.
var refusedRE = regexp.MustCompile(`HTTP error 40[01] `)

// exchange logs in with the login token, unless that has happened, and saves the
// result.
func (l *login) exchange(ctx context.Context) error {
	if l.token == "" {
		return nil
	}

	sum := sha256.Sum256([]byte(l.token))
	id := hex.EncodeToString(sum[:])
	from, _ := config.FileGetValue(l.section, exchangedKey)

	if old, _ := config.FileGetValue(l.section, config.ConfigToken); old != "" && from == id {
		return nil
	}

	if l.refused != nil {
		return l.refused
	}

	// The token is spent once Jotta answers, so the answer needs a place first.
	config.FileSetValue(l.section, "type", jotta)

	if err := config.LoadedData().Save(); err != nil {
		return fmt.Errorf("saving a login: %w", err)
	}

	backend, err := fs.Find(jotta)
	if err != nil {
		return fmt.Errorf("login token: %w", err)
	}

	// Not into the section, which would be left with half a login.
	values := configmap.Simple{}
	_, err = fs.BackendConfig(ctx, l.section, values, backend, configmap.Simple{
		"config_type":         "standard",
		"config_login_token":  l.token,
		"config_non_standard": "false",
	}, fs.ConfigIn{})

	if err != nil && refusedRE.MatchString(err.Error()) {
		l.refused = fmt.Errorf("jotta refused the login token of %s, which works only once: make a new one, replace the old one with it and restart", l.section)

		return l.refused
	}

	if err != nil {
		return fmt.Errorf("login token: %w", err)
	}

	if got, err := oauthutil.GetToken(l.section, values); err != nil || got.RefreshToken == "" {
		return errors.New("login token: Jotta's answer has no login that lasts")
	}

	// Where the repositories are does not change with the login.
	delete(values, "device")
	delete(values, "mountpoint")

	values[exchangedKey] = id
	for key, value := range values {
		config.FileSetValue(l.section, key, value)
	}

	// If it fails it says so, and the login still works until a restart.
	config.SaveConfig()

	return nil
}

// Store is a folder of a remote.
type Store struct {
	login  *login
	folder string
}

// Open takes "Jotta:" or "Jotta:folder". It does not use the network.
func Open(remote string) (*Store, error) {
	section, folder, _ := strings.Cut(remote, ":")

	// No connection string is a section, so none can set options.
	if !config.LoadedData().HasSection(section) {
		return nil, fmt.Errorf("%s has no section %q", config.GetConfigPath(), section)
	}

	// With the environment, which goes before the file.
	_, _, _, options, err := fs.ConfigFs(section + ":") //nolint:dogsled // rclone's
	if err != nil {
		return nil, fmt.Errorf("remote %s: %w", section, err)
	}

	for _, key := range []string{"hard_delete", "no_versions", "trashed_only"} {
		v, ok := options.Get(key)
		if !ok {
			continue
		}

		if on, err := strconv.ParseBool(v); err != nil || on {
			return nil, fmt.Errorf("remote %s: %s is %q, need live files and the trash for undo", section, key, v)
		}
	}

	loginsMu.Lock()
	defer loginsMu.Unlock()

	if logins[section] == nil {
		logins[section] = &login{section: section}
	}

	return &Store{login: logins[section], folder: folder}, nil
}

// Repos returns the names of the folders in the store.
func (s *Store) Repos(ctx context.Context) ([]string, error) {
	f, err := s.login.open(ctx)
	if err != nil {
		return nil, err
	}

	entries, err := f.List(ctx, s.folder)
	if errors.Is(err, fs.ErrorDirNotFound) {
		// Nobody has stored anything yet.
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("listing repositories: %w", err)
	}

	var names []string

	entries.ForDir(func(d fs.Directory) { names = append(names, path.Base(d.Remote())) })

	return names, nil
}

// Repo returns the repository in a folder of the store. With appendOnly only
// locks can be deleted. Nothing can be overwritten either way.
func (s *Store) Repo(name string, appendOnly bool) *Repo {
	return &Repo{login: s.login, folder: path.Join(s.folder, name), appendOnly: appendOnly}
}

// Repo is one repository.
type Repo struct {
	login      *login
	folder     string
	appendOnly bool
}

// Serve answers a request for one object, whose path is /config or
// /<type>/<id>. An error before the header is out leaves the answer to the
// caller, one after it means that the answer is cut short.
func (r *Repo) Serve(w http.ResponseWriter, req *http.Request) error {
	ctx := req.Context()

	f, err := r.login.open(ctx)
	if err != nil {
		return err
	}

	typ, id, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")

	name := path.Join(r.folder, typ, id)
	if typ == "data" {
		name = path.Join(r.folder, typ, id[:2], id)
	}

	// Only these say that there is none. Any other error says nothing.
	o, err := f.NewObject(ctx, name)

	missing := errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound)
	if err != nil && !missing {
		return fmt.Errorf("looking for %s: %w", name, err)
	}

	switch {
	case req.Method == http.MethodPost && !missing,
		req.Method == http.MethodDelete && r.appendOnly && typ != "locks":
		w.WriteHeader(http.StatusForbidden)
	case req.Method == http.MethodPost:
		return put(w, req, f, name, id)
	case req.Method == http.MethodDelete && !missing:
		err := o.Remove(ctx)
		if errors.Is(err, fs.ErrorObjectNotFound) {
			w.WriteHeader(http.StatusNotFound)
		} else if err != nil {
			return fmt.Errorf("removing %s: %w", name, err)
		}
	case missing:
		w.WriteHeader(http.StatusNotFound)
	default:
		return get(w, req, o)
	}

	return nil
}

func get(w http.ResponseWriter, req *http.Request, o fs.Object) error {
	size := o.Size()
	start, end, code := int64(0), size-1, http.StatusOK

	var options []fs.OpenOption

	if v := req.Header.Get("Range"); v != "" {
		want, err := fs.ParseRangeOption(v)

		switch {
		case err != nil:
			start = size
		case want.Start < 0:
			start = max(size-want.End, 0)
		default:
			start = want.Start
			if want.End >= 0 {
				end = min(want.End, end)
			}
		}

		if start > end {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)

			return nil
		}

		code = http.StatusPartialContent
		options = append(options, &fs.RangeOption{Start: start, End: end})
	}

	var body io.ReadCloser = http.NoBody

	if req.Method == http.MethodGet {
		var err error
		if body, err = o.Open(req.Context(), options...); err != nil {
			return fmt.Errorf("opening %s: %w", o.Remote(), err)
		}
	}
	defer body.Close()

	if code == http.StatusPartialContent {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	}

	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.WriteHeader(code)

	if req.Method != http.MethodGet {
		return nil
	}

	if _, err := io.CopyN(w, body, end-start+1); err != nil {
		return fmt.Errorf("reading %s: %w", o.Remote(), err)
	}

	return nil
}

// put stores a new object. The cloud sees nothing before all of it is here and
// matches id, because it would store whatever it gets. The configuration of a
// repository has no id to match.
func put(w http.ResponseWriter, req *http.Request, f fs.Fs, name, id string) error {
	spool, err := os.CreateTemp("", "tsrestic-")
	if err != nil {
		return fmt.Errorf("spooling: %w", err)
	}
	defer spool.Close()

	// Now, so that a kill leaves nothing.
	if err := os.Remove(spool.Name()); err != nil {
		return fmt.Errorf("spooling: %w", err)
	}

	sha, sum := sha256.New(), md5.New() //nolint:gosec // see the import

	size, err := io.Copy(io.MultiWriter(spool, sha, sum), req.Body)
	if err != nil {
		return fmt.Errorf("spooling: %w", err)
	}

	if size != req.ContentLength || id != "" && hex.EncodeToString(sha.Sum(nil)) != id {
		w.WriteHeader(http.StatusBadRequest)

		return nil
	}

	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("spooling: %w", err)
	}

	ctx := req.Context()
	want := hex.EncodeToString(sum.Sum(nil))

	// The time is that of the server, which no client chooses. With the hash
	// at hand, rclone does not spool a second time.
	o, err := f.Put(ctx, spool, object.NewStaticObjectInfo(name, time.Now(), size, true, map[hash.Type]string{hash.MD5: want}, nil))
	if err == nil {
		if got, hashErr := o.Hash(ctx, hash.MD5); hashErr == nil && got == want && o.Size() == size {
			return nil
		}

		err = errors.New("another object is there")
	}

	// It may be there all the same. If it is broken it stays: a name can by now
	// have the good object of another try.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()

	o, lost := f.NewObject(ctx, name)
	if lost != nil {
		return fmt.Errorf("storing %s: %w, then %w", name, err, lost)
	}

	body, lost := o.Open(ctx)
	if lost != nil {
		return fmt.Errorf("storing %s: %w, then %w", name, err, lost)
	}

	got := sha256.New()
	n, lost := io.Copy(got, body)
	if lost = errors.Join(lost, body.Close()); lost != nil {
		return fmt.Errorf("storing %s: %w, then %w", name, err, lost)
	}

	if n == size && bytes.Equal(got.Sum(nil), sha.Sum(nil)) {
		return nil
	}

	return fmt.Errorf("storing %s: %w", name, err)
}

// Each calls visit once for every object of a type, as the cloud lists them. A
// type that nobody has stored yet has no folder.
func (r *Repo) Each(ctx context.Context, typ string, visit Visit) error {
	f, err := r.login.open(ctx)
	if err != nil {
		return err
	}

	// rclone starts a list again that broke off, from its top.
	seen := map[string]bool{}

	dir := path.Join(r.folder, typ)

	err = walk.ListR(ctx, f, dir, true, -1, walk.ListObjects, func(entries fs.DirEntries) error {
		for _, e := range entries {
			name := path.Base(e.Remote())
			if seen[name] {
				continue
			}

			seen[name] = true

			if err := visit(name, e.Size(), e.ModTime(ctx)); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil && (!errors.Is(err, fs.ErrorDirNotFound) || len(seen) > 0) {
		return fmt.Errorf("listing %s: %w", typ, err)
	}

	// A prune trusts these two to be whole. Clients may add to them meanwhile, so
	// not for them.
	if r.appendOnly || typ != "snapshots" && typ != "index" {
		return nil
	}

	return r.compare(ctx, f, dir, seen)
}

// compare lists a folder in the other way that the cloud has, and fails if the
// names differ.
func (r *Repo) compare(ctx context.Context, f fs.Fs, dir string, seen map[string]bool) error {
	entries, err := f.List(ctx, dir)
	if err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
		return fmt.Errorf("listing %s: %w", dir, err)
	}

	same, others := 0, 0

	entries.ForObject(func(o fs.Object) {
		if seen[path.Base(o.Remote())] {
			same++
		} else {
			others++
		}
	})

	if same != len(seen) || others > 0 {
		return fmt.Errorf("listing %s: %d names, but the folder lacks %d of them and has %d others", dir, len(seen), len(seen)-same, others)
	}

	return nil
}
