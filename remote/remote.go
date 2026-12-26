// Package remote stores repositories in a cloud, through the storage interface
// of rclone.
package remote

import (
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

	mu sync.Mutex
	fs fs.Fs
	// refused is the answer to token, if asking again is of no use.
	refused error
}

// logins has one per section for the whole process: each Fs renews the token
// for itself, and Jotta ends a login whose tokens diverge.
var (
	loginsMu sync.Mutex
	logins   = map[string]*login{}
)

// open returns the Fs, and logs in if nobody has yet. Not done at start, where
// a cloud that is away would stop the repositories on disk too.
func (l *login) open(ctx context.Context) (fs.Fs, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.fs != nil {
		return l.fs, nil
	}

	// Whoever waited in vain for others must not try after its time.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	// The Fs keeps the context to renew its token, long after this request. And
	// a client that hangs up must not cut off the answer to a login token.
	ctx = context.WithoutCancel(ctx)

	if err := l.exchange(ctx); err != nil {
		if old, _ := config.FileGetValue(l.section, config.ConfigToken); old == "" {
			return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}

		fs.Errorf(l.section, "keeping the login of before: %v", err)
	}

	f, err := fs.NewFs(ctx, l.section+":")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}

	l.fs = f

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

	if v, ok := options.Get("hard_delete"); ok {
		if hard, err := strconv.ParseBool(v); err != nil || hard {
			return nil, fmt.Errorf("remote %s: hard_delete is %q, but the trash is the only way back from a bad prune", section, v)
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
		if err := o.Remove(ctx); err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
			return fmt.Errorf("removing %s: %w", name, err)
		}
	case req.Method == http.MethodDelete:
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
	stored := func(ctx context.Context, o fs.Object) bool {
		got, err := o.Hash(ctx, hash.MD5)

		return err == nil && got == want && o.Size() == size
	}

	// The time is that of the server, which no client chooses. With the hash
	// at hand, rclone does not spool a second time.
	o, err := f.Put(ctx, spool, object.NewStaticObjectInfo(name, time.Now(), size, true, map[hash.Type]string{hash.MD5: want}, nil))
	if err == nil && stored(ctx, o) {
		return nil
	}

	if err == nil {
		err = errors.New("another object is there")
	}

	// It may be there all the same. If it is broken it has to go: nobody could
	// replace it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()

	switch o, lost := f.NewObject(ctx, name); {
	case lost != nil:
		return fmt.Errorf("storing %s: %w, then %w", name, err, lost)
	case stored(ctx, o):
		return nil
	default:
		return fmt.Errorf("storing %s: %w", name, errors.Join(err, o.Remove(ctx)))
	}
}

// Each calls visit for every object of a type, as the cloud lists them. A type
// that nobody has stored yet has no folder.
func (r *Repo) Each(ctx context.Context, typ string, visit Visit) error {
	f, err := r.login.open(ctx)
	if err != nil {
		return err
	}

	// rclone starts a list again that broke off, from its top.
	seen := map[string]bool{}

	err = walk.ListR(ctx, f, path.Join(r.folder, typ), true, -1, walk.ListObjects, func(entries fs.DirEntries) error {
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
	if errors.Is(err, fs.ErrorDirNotFound) && len(seen) == 0 {
		return nil
	}

	if err != nil {
		return fmt.Errorf("listing %s: %w", typ, err)
	}

	return nil
}
