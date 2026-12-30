package serve

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/prune"
	"github.com/kradalby/tsrestic/remote"
)

// pruneSite is a site whose store "s" is for real repositories. The caller may do
// everything in it.
type pruneSite struct {
	*site

	// restics has a line with the PID and the arguments of each restic that a
	// prune starts, and environs has what else it can be seen with.
	restics, environs string
	// bin is the real restic.
	bin string
	// journal is what the server logs.
	journal *lockedBuffer
	// before sees each request of a restic, and each list that a prune reads,
	// ahead of the storage.
	before atomic.Pointer[func(*http.Request)]
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// watched is the storage of a prune, with a test before it.
type watched struct {
	storage

	before func(*http.Request)
}

func (w watched) Serve(rw http.ResponseWriter, r *http.Request) error {
	w.before(r)

	return w.storage.Serve(rw, r)
}

func (w watched) Each(ctx context.Context, typ string, visit remote.Visit) error {
	w.before(httptest.NewRequestWithContext(ctx, http.MethodGet, "/"+typ+"/", nil))

	return w.storage.Each(ctx, typ, visit)
}

func newPruneSite(t *testing.T, backend string) *pruneSite {
	t.Helper()

	dir := t.TempDir()
	journal := &lockedBuffer{}
	s := &pruneSite{
		site: newSite(t, backend), journal: journal,
		restics: filepath.Join(dir, "restics"), environs: filepath.Join(dir, "environs"),
	}
	log := slog.New(slog.NewTextHandler(io.MultiWriter(journal, t.Output()), nil))
	s.log = log

	h := &node{
		name: "n", conf: s.conf.Tailnets["n"], stores: s.stores["n"], tailnet: s.tailnet, metrics: s.metrics,
		lockDir: s.lockDir("n"), pruneSlot: s.pruneSlot, stop: s.stop, log: log,
	}

	srv := httptest.NewUnstartedServer(nil)
	srv.Config = httpServer(h, log)
	srv.Start()
	t.Cleanup(srv.Close)

	s.handler, s.url, s.addr = h, srv.URL, srv.Listener.Addr().String()

	s.tailnet.grant(`{"action":["read","append","prune"],"repo":["s/*"]}`)
	s.keep("mine", keepTwo)
	s.watch(func(*http.Request) {})

	open := *s.open.Load()
	wrapped := func(repo string, appendOnly bool) (storage, error) {
		st, err := open(repo, appendOnly)
		if err != nil || appendOnly {
			return st, err
		}

		return watched{st, func(r *http.Request) { (*s.before.Load())(r) }}, nil
	}
	s.open.Store(&wrapped)

	run := runDir(t)
	t.Cleanup(func() {
		left, err := os.ReadDir(run)
		require.NoError(t, err)
		require.Empty(t, left, "a socket is left")
	})
	// Ahead of that, so nothing runs any more by then.
	t.Cleanup(srv.Close)
	t.Setenv("RUNTIME_DIRECTORY", run)
	t.Setenv("RESTIC_CACHE_DIR", filepath.Join(dir, "cache"))

	s.fakeRestic(t)
	fakes(t, "zfs", zfsAnswers(ago(time.Hour)))

	return s
}

// runDir is for the socket of a prune, whose path may not be as long as that of a
// TempDir can get.
func runDir(t *testing.T) string {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "r")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	return dir
}

func (s *pruneSite) fakeRestic(t *testing.T) {
	t.Helper()

	var err error

	s.bin, err = exec.LookPath("restic")
	require.NoError(t, err)
	fakes(t, "restic", fmt.Sprintf("echo \"$$ $*\" >>'%s'\nenv >>'%s'\nexec '%s' \"$@\"", s.restics, s.environs, s.bin))
}

// keep sets the rules for a repository.
func (s *site) keep(repo string, rules ...string) {
	st := s.conf.Tailnets["n"].Stores["s"]

	if st.Prune == nil {
		st.Prune = map[string]*config.Prune{}
	}

	st.Prune[repo] = &config.Prune{Keep: rules}
}

// fakes puts a script ahead of the program with that name.
func fakes(t *testing.T, name, script string) {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func (s *pruneSite) watch(f func(*http.Request)) { s.before.Store(&f) }

func (s *site) dir(repo string) string { return filepath.Join(s.root, "s", repo) }

// started returns the arguments of each restic since the last call.
func (s *pruneSite) started(t *testing.T) []string {
	t.Helper()

	log, err := os.ReadFile(s.restics)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	require.NoError(t, err)
	require.NoError(t, os.Remove(s.restics))

	var started []string

	for line := range strings.Lines(string(log)) {
		_, args, _ := strings.Cut(strings.TrimSpace(line), " ")
		started = append(started, args)
	}

	return started
}

// restic is a client on the directory of the repository, which looks the same on
// both backends. It does not count as started.
func (s *pruneSite) restic(t *testing.T, repo string, args ...string) (string, error) {
	t.Helper()

	log, _ := os.ReadFile(s.restics)
	defer os.WriteFile(s.restics, log, 0o600)

	return runRestic(t, s.dir(repo), append([]string{"-q"}, args...)...)
}

func (s *pruneSite) must(t *testing.T, repo string, args ...string) string {
	t.Helper()

	out, err := s.restic(t, repo, args...)
	require.NoError(t, err)

	return out
}

func (s *pruneSite) snapshots(t *testing.T) []string {
	t.Helper()

	var list []struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal([]byte(s.must(t, "mine", "snapshots", "--no-lock", "--json")), &list))

	ids := []string{}
	for _, sn := range list {
		ids = append(ids, sn.ID)
	}

	return ids
}

// A new repository with the password "geheim". One from restic init takes half a
// second to open, and these tests do that hundreds of times.
const (
	emptyConfig = "OVSln0PNaI9chOWv2ZU1kYPvyfZWpjzbMRNBIdOF1ubp9oSVh9YUeX31uth8X06//GNwgInRomOksjgP8Sll7vvqDdN8O4c2Z3ubGe9oHAV+OLlG900e7MpzKke6UUiX2aLCPJHV+nI2p2QP8pJSKWaIM2FcwJ4yzqq3O6cJWZcE+rA8AGmp0ZsPxD4d+fb53R0t0VHPe4eTbTI="
	emptyKey    = `{"created":"2000-01-01T00:00:00Z","username":"test","hostname":"test","kdf":"scrypt","N":128,"r":1,"p":1,"salt":"f8gSX0WI1LuH3rX1N2X6bmW6jj64EKuDQ5XNjoMl0B5WiLw3MNM/G0pcJ0a4k0kivHqmg3y+Z8HvHx0Fodt2XQ==","data":"cBsCW84ldDHyQvKEkwKTJkRe4j0CdUjfpim52Ee5RBXRmwaECQPTHM+UyD/9nyk4+XekiBW5WUKmEklHrbFdChPLZk7F77PbnQJSg93IncI62o22DyscoFRF4iTyI47vZfQ4+uCQtzktN8sutbMvr3SmzBvKgIAhbEfMP53Xj3wzgUOjp0FSgZJKLYFEoprIX6PKy0yYIqxYKw+bSuC1uw=="}`
)

func (s *pruneSite) init(t *testing.T, repo string) {
	t.Helper()

	for _, dir := range []string{"data", "index", "keys", "locks", "snapshots"} {
		require.NoError(t, os.MkdirAll(filepath.Join(s.dir(repo), dir), 0o700))
	}

	conf, err := base64.StdEncoding.DecodeString(emptyConfig)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(s.dir(repo), "config"), conf, 0o600))

	id := sha256.Sum256([]byte(emptyKey))
	require.NoError(t, os.WriteFile(filepath.Join(s.dir(repo), "keys", hex.EncodeToString(id[:])), []byte(emptyKey), 0o600))
}

// filled is where fill keeps what it made, for the next test.
var filled string

// fill makes a repository with a backup at each age. All have a part in common
// with those after them, so a prune has to repack. Each call with the same ages
// returns the same directory, as it was.
func (s *pruneSite) fill(t *testing.T, repo string, ages ...time.Duration) (src string) {
	t.Helper()

	made := filepath.Join(filled, fmt.Sprint(ages))
	src = filepath.Join(made, "src")
	files, kept := filepath.Join(made, "files"), filepath.Join(made, "repo")

	if _, err := os.Stat(kept); err != nil {
		s.init(t, repo)
		require.NoError(t, os.MkdirAll(src, 0o700))

		for i, age := range ages {
			for _, name := range []string{"changes", fmt.Sprintf("stays%d", i)} {
				content := make([]byte, 100_000)
				rand.Read(content)
				require.NoError(t, os.WriteFile(filepath.Join(src, name), content, 0o600))
			}

			s.must(t, repo, "backup", "--time", time.Now().Add(-age).Format(time.DateTime), src)
		}

		require.NoError(t, os.CopyFS(files, os.DirFS(src)))
		require.NoError(t, os.CopyFS(kept, os.DirFS(s.dir(repo))))

		return src
	}

	for to, from := range map[string]string{src: files, s.dir(repo): kept} {
		require.NoError(t, os.RemoveAll(to))
		require.NoError(t, os.CopyFS(to, os.DirFS(from)))
	}

	return src
}

// copy returns a new site with the same "mine", sooner than fill makes one.
func (s *pruneSite) copy(t *testing.T, backend string) *pruneSite {
	t.Helper()

	c := newPruneSite(t, backend)
	require.NoError(t, os.RemoveAll(c.dir("mine")))
	require.NoError(t, os.CopyFS(c.dir("mine"), os.DirFS(s.dir("mine"))))

	return c
}

// fiveAges with keepTwo leave the last two.
var fiveAges = []time.Duration{40 * time.Hour, 30 * time.Hour, 20 * time.Hour, 10 * time.Hour, 0}

const keepTwo = "--keep-within=15h"

// mine returns each file of "mine" but its locks, with its content and
// time.
func (s *pruneSite) mine(t *testing.T) map[string]string {
	t.Helper()

	files := map[string]string{}

	require.NoError(t, filepath.WalkDir(s.dir("mine"), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			if d != nil && d.Name() == "locks" {
				return fs.SkipDir
			}

			return err
		}

		st, err := d.Info()
		require.NoError(t, err)
		content, err := os.ReadFile(path)
		require.NoError(t, err)

		files[strings.TrimPrefix(path, s.dir("mine")+"/")] = fmt.Sprintf("%s %x", st.ModTime(), sha256.Sum256(content))

		return nil
	}))

	return files
}

// backups are the files of mine that cannot be built again.
func (s *pruneSite) backups(t *testing.T) map[string]string {
	t.Helper()

	files := s.mine(t)
	maps.DeleteFunc(files, func(name, _ string) bool { return strings.HasPrefix(name, "index/") })

	return files
}

func (s *pruneSite) locks(t *testing.T) []string {
	t.Helper()

	locks, err := filepath.Glob(filepath.Join(s.dir("mine"), "locks", "*"))
	require.NoError(t, err)

	// restic on a directory first writes to another name.
	return slices.DeleteFunc(locks, func(name string) bool { return strings.Contains(name, "-tmp-") })
}

// prune asks for one of "mine" as the command of a client does, and returns what it prints.
func (s *site) prune(t *testing.T) (string, error) {
	t.Helper()

	return s.pruneWith(t.Context(), t, "mine")
}

func (s *site) pruneWith(ctx context.Context, t *testing.T, repo string) (string, error) {
	t.Helper()

	// A run that waits for good must fail its test, and not hang it.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	out := &lockedBuffer{}
	err := prune.Ask(ctx, s.url+"/s/"+repo, []byte("geheim\n"), io.MultiWriter(out, t.Output()))

	return out.String(), err
}

// refused asks for a prune of "mine" that must fail for the reason, and change
// nothing.
func (s *pruneSite) refused(t *testing.T, want error, reason string) string {
	t.Helper()

	before := s.mine(t)
	out, err := s.prune(t)
	require.ErrorIs(t, err, want)
	require.Contains(t, out+err.Error(), reason)
	require.Equal(t, before, s.mine(t))

	return out
}

func TestPrune(t *testing.T) {
	eachBackendSlow(t, func(t *testing.T, backend string) {
		s := newPruneSite(t, backend)
		src := s.fill(t, "mine", fiveAges...)
		all, before := s.snapshots(t), s.backups(t)
		s.keep("mine", keepTwo, "--keep-hourly=1")

		out, err := s.prune(t)
		require.NoError(t, err)

		steps := []string{
			"cat config --no-cache --no-lock",
			"snapshots --json --no-lock",
			"repair index --read-all-packs --retry-lock=30m",
			"check --read-data --retry-lock=30m",
			"forget --retry-lock=30m " + keepTwo + " --keep-hourly=1",
			"prune --retry-lock=30m",
		}
		require.Equal(t, steps, s.started(t))

		for _, step := range steps {
			require.Contains(t, out, "tsrestic: restic "+step+"\n")
		}

		require.Contains(t, out, "no errors were found", "what restic says")

		require.ElementsMatch(t, all[3:], s.snapshots(t))
		s.must(t, "mine", "check", "--read-data")

		after := s.backups(t)
		gone := 0

		for name := range before {
			if _, ok := after[name]; !ok && strings.HasPrefix(name, "data/") {
				gone++
			}
		}

		require.Positive(t, gone)

		labels := []string{"n", "s", "mine"}
		require.InDelta(t, 1, testutil.ToFloat64(s.metrics.pruned.WithLabelValues(labels...)), 0)
		require.InDelta(t, time.Now().Unix(), testutil.ToFloat64(s.metrics.prunedAt.WithLabelValues(labels...)), 60)

		// It let go of the repository.
		s.must(t, "mine", "backup", src)

		_, err = s.prune(t)
		require.NoError(t, err)
		require.Empty(t, s.locks(t))
	})
}

// TestPasswordStaysInside looks at all that a run leaves or shows.
func TestPasswordStaysInside(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	// The clients that filled it do have the password there.
	require.NoError(t, os.RemoveAll(s.environs))

	var visible lockedBuffer

	s.watch(func(*http.Request) {
		if runtime.GOOS == "linux" {
			pid, _ := s.last()
			for _, name := range []string{"cmdline", "environ"} {
				text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, name))
				visible.Write(text)
			}
		}

		filepath.WalkDir(os.Getenv("RUNTIME_DIRECTORY"), func(path string, d fs.DirEntry, _ error) error {
			if d != nil && d.Type().IsRegular() {
				text, _ := os.ReadFile(path)
				visible.Write(text)
			}

			return nil
		})
	})

	good, err := s.prune(t)
	require.NoError(t, err)

	// A wrong one gets into the error of restic, if anything does.
	var bad bytes.Buffer
	require.ErrorIs(t, prune.Ask(t.Context(), s.url+"/s/mine", []byte("geheimer"), &bad), prune.ErrFailed)
	require.Contains(t, bad.String(), "wrong password")

	restics, err := os.ReadFile(s.restics)
	require.NoError(t, err)
	environs, err := os.ReadFile(s.environs)
	require.NoError(t, err)

	// Without the text in a failure, which has the environment of whoever tests.
	if runtime.GOOS == "linux" {
		require.Positive(t, strings.Count(visible.String(), "RESTIC_REPOSITORY"), "looked at the wrong process")
	}

	require.Positive(t, strings.Count(string(environs), "RESTIC_REPOSITORY"))

	families, err := s.gather.Gather()
	require.NoError(t, err)

	for name, text := range map[string]string{
		"/proc": visible.String(), "arguments": string(restics), "environment": string(environs), "journal": s.journal.String(),
		"answer": good + bad.String(), "metrics": fmt.Sprint(families),
	} {
		require.Zero(t, strings.Count(text, "geheim"), name)
	}
}

// TestPruneRefused: nothing starts for a caller who may not, or without rules.
func TestPruneRefused(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newPruneSite(t, backend)
		s.fill(t, "mine", fiveAges...)
		s.keep("missing", keepTwo)

		s.watch(func(r *http.Request) {
			if r.Method != http.MethodHead {
				t.Errorf("%s %s", r.Method, r.URL)
			}
		})

		before := s.mine(t)

		for name, tt := range map[string]struct {
			grant string
			repo  string
			want  string
		}{
			"no prune action": {`{"action":["read","append"],"repo":["s/*"]}`, "mine", "403 Forbidden: action on"},
			"other repo":      {`{"action":["prune"],"repo":["s/other"]}`, "mine", "403 Forbidden: action on"},
			"no rules":        {`{"action":["prune"],"repo":["s/*"]}`, "other", "403 Forbidden: the server has no prune rules"},
			"no repository":   {`{"action":["prune"],"repo":["s/*"]}`, "missing", "404 Not Found"},
		} {
			s.tailnet.grant(tailcfg.RawMessage(tt.grant))

			err := prune.Ask(t.Context(), s.url+"/s/"+tt.repo, []byte("geheim"), io.Discard)
			require.ErrorIs(t, err, prune.ErrRefused, name)
			require.ErrorContains(t, err, tt.want, name)
		}

		s.tailnet.grant(`{"action":["prune"],"repo":["s/*"]}`)

		// The command of a client does not send these.
		require.Equal(t, 400, first(s.do(t, http.MethodPost, "/s/mine/?prune=true", "\n")))
		require.Equal(t, 413, s.raw(t, "POST /s/mine/?prune=true HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"+
			fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", prune.MaxPassword+1, strings.Repeat("x", prune.MaxPassword+1))))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/s/mine/?prune=true", unread{t})
		req.ContentLength = prune.MaxPassword + 1
		rec := httptest.NewRecorder()
		s.handler.ServeHTTP(rec, req)
		require.Equal(t, 413, rec.Code)

		if backend == "disk" {
			require.NoError(t, os.Remove(filepath.Join(s.root, "s", marker)))
			require.ErrorContains(t, prune.Ask(t.Context(), s.url+"/s/mine", []byte("geheim"), io.Discard), "503")
		}

		require.Empty(t, s.started(t))
		require.Equal(t, before, s.mine(t))
		require.Zero(t, testutil.CollectAndCount(s.metrics.pruned), "no run")
	})
}

// unread fails the test if anyone reads the password.
type unread struct{ t *testing.T }

func (u unread) Read([]byte) (int, error) {
	u.t.Error("read the password")

	return 0, io.EOF
}

func (unread) Close() error { return nil }

func TestPruneHTTPS(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)

	call := func(srv *httptest.Server) (int, string) {
		t.Helper()

		resp, err := srv.Client().Post(srv.URL+"/s/mine/?prune=true", "", strings.NewReader("geheim"))
		require.NoError(t, err)
		defer resp.Body.Close()

		out, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(out)
	}

	plain, encrypted := httptest.NewUnstartedServer(nil), httptest.NewUnstartedServer(nil)
	plain.Config, encrypted.Config = httpServer(s.handler, s.log), httpServer(s.handler, s.log)

	plain.Start()
	encrypted.StartTLS()
	t.Cleanup(plain.Close)
	t.Cleanup(encrypted.Close)

	s.conf.Tailnets["n"].PruneHTTPS = true

	code, out := call(plain)
	require.Equal(t, 403, code)
	require.Contains(t, out, "needs https")
	require.Empty(t, s.started(t))

	require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/config", "")), "all else goes on")

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/s/mine/?prune=true", unread{t})
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, req)
	require.Equal(t, 403, rec.Code)
	// Or net/http reads it to use the connection again.
	require.Equal(t, "close", rec.Header().Get("Connection"))

	code, out = call(encrypted)
	require.Equal(t, 200, code)
	require.True(t, strings.HasSuffix(out, "\n"+prune.Done+"\n"), out)
	require.Len(t, s.started(t), 6)

	s.conf.Tailnets["n"].PruneHTTPS = false

	code, out = call(plain)
	require.Equal(t, 200, code)
	require.True(t, strings.HasSuffix(out, "\n"+prune.Done+"\n"), out)
	require.Len(t, s.started(t), 6)
}

// TestEnvironment: what the server may use is too little for the restic of a big
// repository, and the shell that started it may be set up for another one.
func TestEnvironment(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	require.NoError(t, os.RemoveAll(s.environs))

	inherited := map[string]string{
		"GOMEMLIMIT":              "800MiB",
		"RESTIC_PASSWORD_COMMAND": "echo wrong",
		"RESTIC_REPOSITORY_FILE":  "/dev/null",
		"RESTIC_PACK_SIZE":        "nonsense",
	}
	for name, value := range inherited {
		t.Setenv(name, value)
	}

	_, err := s.prune(t)
	require.NoError(t, err)

	env, err := os.ReadFile(s.environs)
	require.NoError(t, err)
	require.Contains(t, string(env), "RESTIC_PASSWORD_FILE=")
	require.Contains(t, string(env), "RESTIC_CACHE_DIR=")

	for name := range inherited {
		require.NotContains(t, string(env), name+"=")
	}
}

// TestLeftovers: a run that was killed after it forgot leaves packs that the
// next one removes, though that has nothing to forget.
func TestLeftovers(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	s.must(t, "mine", "forget", keepTwo)

	keep, before := s.snapshots(t), s.backups(t)

	_, err := s.prune(t)
	require.NoError(t, err)
	require.ElementsMatch(t, keep, s.snapshots(t))
	require.Less(t, len(s.backups(t)), len(before))
	s.must(t, "mine", "check", "--read-data")
}

func ago(d time.Duration) string { return fmt.Sprintf("echo %d", time.Now().Add(-d).Unix()) }

// zfsAnswers is a zfs with a dataset for the store, and what it says of its
// snapshots.
func zfsAnswers(snapshots string) string {
	return `case "$*" in
"list -H -o name /"*"/s/"*) echo tank/undo ;;
"list -Hp -t snapshot -d 1 -o creation -S creation tank/undo") ` + snapshots + `
: ;;
*) exit 1 ;;
esac`
}

func TestUndo(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)

	for _, tt := range []struct {
		name string
		zfs  string
		want string
	}{
		{"none", "", "has no snapshot"},
		{"no dataset", "exit 1", "exit status 1"},
		{"a list that breaks", ago(time.Hour) + "; exit 1", "exit status 1"},
		{"not a time", "echo -", "parsing"},
		{"too old", ago(26 * time.Hour), "26h0m0s old"},
		{"in the future", ago(-time.Hour), "-1h0m0s old"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fakes(t, "zfs", zfsAnswers(tt.zfs))

			out := s.refused(t, prune.ErrFailed, tt.want)
			require.Contains(t, out, errNoUndo.Error())
			require.Empty(t, s.started(t))
			require.Zero(t, testutil.ToFloat64(s.metrics.pruned.WithLabelValues("n", "s", "mine")))
		})
	}

	t.Run("no zfs", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		s.refused(t, prune.ErrFailed, errNoUndo.Error())
	})

	// It goes while restic reads.
	gone := filepath.Join(t.TempDir(), "gone")

	fakes(t, "zfs", zfsAnswers(fmt.Sprintf("[ -e '%s' ] || %s", gone, ago(time.Hour))))
	s.watch(func(*http.Request) {
		if s.step() == "check" {
			os.WriteFile(gone, nil, 0o600)
		}
	})

	before := s.backups(t)
	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, "has no snapshot")
	require.Equal(t, "check", s.step())
	require.Equal(t, before, s.backups(t))
	s.watch(func(*http.Request) {})

	fakes(t, "zfs", zfsAnswers(ago(24*time.Hour)+"; "+ago(26*time.Hour)))

	_, err = s.prune(t)
	require.NoError(t, err)
}

func TestDates(t *testing.T) {
	junk := func(name string) func(*testing.T, *pruneSite) string {
		return func(t *testing.T, s *pruneSite) string {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(s.dir("mine"), "snapshots", name), []byte("junk"), 0o600))

			return name
		}
	}
	made := func(age time.Duration) func(*testing.T, *pruneSite) string {
		return func(t *testing.T, s *pruneSite) string {
			t.Helper()
			s.must(t, "mine", "backup", "--time", time.Now().Add(-age).Format(time.DateTime), t.TempDir())

			return ""
		}
	}

	for _, tt := range []struct {
		name string
		add  func(*testing.T, *pruneSite) string
		want error
	}{
		{"47 h back", made(47 * time.Hour), nil},
		{"49 h back", made(49 * time.Hour), errDates},
		{"49 h ahead", made(-49 * time.Hour), errDates},
		{"a name that restic ignores", junk("junk"), errDates},
		{"junk", junk(hex.EncodeToString(make([]byte, 32))), prune.ErrFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newPruneSite(t, "disk")
			s.fill(t, "mine", 30*time.Hour, 0)

			known := s.snapshots(t)
			name := tt.add(t, s)
			before := s.mine(t)
			s.keep("mine", "--keep-within=1h")

			out, err := s.prune(t)

			if tt.want == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, prune.ErrFailed)

			if tt.want == errDates { //nolint:errorlint // which case it is
				require.Contains(t, out, errDates.Error())

				if name == "" {
					name = slices.DeleteFunc(s.snapshots(t), func(id string) bool { return slices.Contains(known, id) })[0]
				}

				require.Contains(t, out, name)

				for _, id := range known {
					require.NotContains(t, out, id)
				}
			} else {
				require.Contains(t, out, "restic snapshots: exit status")
			}

			require.Len(t, s.started(t), 2)
			require.Equal(t, before, s.mine(t))
		})
	}
}

// TestSnapshotGone: somebody else deletes in the repository.
func TestSnapshotGone(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 30*time.Hour, 0)

	gone := s.snapshots(t)[0]

	var lists atomic.Int64

	s.watch(func(r *http.Request) {
		// The server reads the first two.
		if r.URL.Path == "/snapshots/" && lists.Add(1) == 3 {
			os.Remove(filepath.Join(s.dir("mine"), "snapshots", gone))
		}
	})

	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, "a list of snapshots lacks 1 and has 0 others")
	require.Len(t, s.started(t), 2)
}

// TestJunkSnapshots: a client adds snapshots with times that the server cannot
// doubt. They fill every count, and a window keeps the good ones all the same.
func TestJunkSnapshots(t *testing.T) {
	for _, tt := range []struct {
		rules []string
		left  int
	}{
		// config refuses this one.
		{[]string{"--keep-daily=2"}, 0},
		{[]string{"--keep-daily=2", "--keep-within=7d"}, len(fiveAges)},
	} {
		s := newPruneSite(t, "disk")
		src := s.fill(t, "mine", fiveAges...)
		good := s.snapshots(t)
		s.keep("mine", tt.rules...)

		// Never on the same day.
		for _, ahead := range []time.Duration{20 * time.Hour, 46 * time.Hour} {
			s.must(t, "mine", "backup", "--time", time.Now().Add(ahead).Format(time.DateTime), src)
		}

		_, err := s.prune(t)
		require.NoError(t, err)

		left := slices.DeleteFunc(s.snapshots(t), func(id string) bool { return !slices.Contains(good, id) })
		require.Len(t, left, tt.left, tt.rules)
	}
}

// setForTesting changes a limit until the end of the test.
func setForTesting[T any](t *testing.T, limit *T, value T) {
	t.Helper()

	before := *limit
	*limit = value

	t.Cleanup(func() { *limit = before })
}

// SetPollForTesting makes the wait for clients short.
func SetPollForTesting(t *testing.T, interval, atMost time.Duration) {
	t.Helper()

	setForTesting(t, &pollInterval, interval)
	setForTesting(t, &waitTime, atMost)
}

// leaveLock kills a backup, whose lock then has the name of this machine and the PID
// of nobody. restic unlock would take it for dead at once.
func (s *pruneSite) leaveLock(t *testing.T) string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "restic", "-r", s.dir("mine"), "backup", "--stdin")
	cmd.Env = append(os.Environ(), "RESTIC_PASSWORD=geheim")
	in, err := cmd.StdinPipe()
	require.NoError(t, err)

	defer in.Close()

	require.NoError(t, cmd.Start())
	require.Eventually(t, func() bool { return len(s.locks(t)) > 0 }, time.Minute, 10*time.Millisecond)
	require.NoError(t, cmd.Process.Kill())
	require.Error(t, cmd.Wait())

	s.started(t)

	return s.locks(t)[0]
}

func TestWaitsForClient(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	lock := s.leaveLock(t)
	age := func(d time.Duration) {
		at := time.Now().Add(-d)
		require.NoError(t, os.Chtimes(lock, at, at))
	}

	looks := make(chan struct{}, 10000)

	s.watch(func(r *http.Request) {
		if r.URL.Path == "/locks/" && s.step() == "" {
			looks <- struct{}{}
		}
	})

	SetPollForTesting(t, 10*time.Millisecond, 100*time.Millisecond)
	age(34 * time.Minute)
	s.refused(t, prune.ErrFailed, errClients.Error())
	require.FileExists(t, lock)
	require.Empty(t, s.started(t))

	SetPollForTesting(t, 10*time.Millisecond, time.Minute)

	done := make(chan error, 1)

	go func() {
		_, err := s.prune(t)
		done <- err
	}()

	for len(looks) > 0 {
		<-looks
	}

	for range 5 {
		<-looks
	}

	require.NotContains(t, s.journal.String(), "hold taken")
	require.Equal(t, 200, s.add(t, "data", "of the backup that has the lock"))
	require.FileExists(t, lock)
	age(36 * time.Minute)
	require.NoError(t, <-done)
	require.Contains(t, s.journal.String(), "hold taken")
	require.NoFileExists(t, lock)
}

// await returns at the end of the test too, or a failed one would hang.
func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()

	select {
	case <-ch:
	case <-t.Context().Done():
	}
}

// inBackground asks for a prune, and returns when the server has the call.
func (s *pruneSite) inBackground(ctx context.Context, t *testing.T, repo string) <-chan error {
	t.Helper()

	calls := func() int { return strings.Count(s.journal.String(), "prune asked for") }
	before, done := calls(), make(chan error, 1)

	go func() {
		_, err := s.pruneWith(ctx, t, repo)
		done <- err
	}()

	require.Eventually(t, func() bool { return calls() > before }, 20*time.Second, time.Millisecond)

	return done
}

// TestOneAtATime: a second call for the same repository is refused, and one for
// another waits.
func TestOneAtATime(t *testing.T) {
	eachBackendSlow(t, func(t *testing.T, backend string) {
		s := newPruneSite(t, backend)
		s.fill(t, "mine", fiveAges...)
		s.fill(t, "second", 0)
		s.keep("second", keepTwo)

		reached, proceed := make(chan struct{}, 1000), make(chan struct{})

		s.watch(func(r *http.Request) {
			if s.step() == "check" && strings.HasPrefix(r.URL.Path, "/data/") {
				reached <- struct{}{}

				await(t, proceed)
			}
		})

		running := s.inBackground(t.Context(), t, "mine")
		<-reached

		started := len(s.lines())
		s.refused(t, prune.ErrRefused, "409 Conflict")

		second := s.inBackground(t.Context(), t, "second")

		require.Equal(t, 503, s.add(t, "data", "x"))
		require.Never(t, func() bool { return len(s.lines()) > started }, time.Second, 10*time.Millisecond)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/second/data/"+id("x"), "x")), "no hold while it waits")
		require.Empty(t, second)
		close(proceed)
		require.NoError(t, <-running)
		require.NoError(t, <-second)
	})
}

// TestSlotForWork: a repository whose clients are at work does not keep the slot
// from others. Whoever comes while it waits for the slot counts, too.
func TestSlotForWork(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	s.fill(t, "second", 0)
	s.keep("second", keepTwo)
	SetPollForTesting(t, 10*time.Millisecond, time.Minute)

	lock := s.file("locks", id("a lock"))
	require.Equal(t, 200, s.add(t, "locks", "a lock"))

	out, done := &lockedBuffer{}, make(chan error, 1)

	go func() { done <- prune.Ask(t.Context(), s.url+"/s/mine", []byte("geheim"), out) }()

	heard := 0
	// says waits until the run says it, after what the last call heard.
	says := func(text string) {
		t.Helper()

		at := -1

		require.Eventually(t, func() bool {
			at = strings.Index(out.String()[heard:], text)

			return at >= 0 || len(done) > 0
		}, 20*time.Second, time.Millisecond)
		require.GreaterOrEqual(t, at, 0, "it ended without %q: %s", text, out)
		heard += at + len(text)
	}

	const client, slot = "waiting for clients", "waiting for other prunes"

	says(client)

	_, err := s.pruneWith(t.Context(), t, "second")
	require.NoError(t, err)
	require.NotContains(t, out.String(), slot)
	s.started(t)

	unlock := func() {
		t.Helper()
		require.Equal(t, 200, first(s.do(t, http.MethodDelete, "/s/mine/locks/"+id("a lock"), "")))
	}

	// It saw no lock and now waits for the slot, when the client comes back.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	require.NoError(t, s.pruneSlot.Acquire(ctx, 1))
	unlock()
	says(slot)
	require.Equal(t, 200, s.add(t, "locks", "a lock"))
	s.pruneSlot.Release(1)
	says(client)

	// It let go of the slot, or this would not get it.
	require.NoError(t, s.pruneSlot.Acquire(ctx, 1))
	require.False(t, s.isClosed())
	require.Empty(t, s.started(t))

	// The next lock is dead. It goes without the slot, as storage may hang.
	unlock()
	says(slot)
	require.Equal(t, 200, s.add(t, "locks", "a lock"))

	old := time.Now().Add(-36 * time.Minute)
	require.NoError(t, os.Chtimes(lock, old, old))
	s.store.writesTo("mine").addLock(id("a lock"), old, false)

	free := make(chan bool, 1)

	s.watch(func(r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Path == "/locks/"+id("a lock") {
			got := s.pruneSlot.TryAcquire(1)
			if got {
				s.pruneSlot.Release(1)
			}

			free <- got
		}
	})
	s.pruneSlot.Release(1)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		require.Fail(t, "the run does not end", out.String())
	}

	require.Len(t, free, 1, "nobody removed the dead lock")
	require.True(t, <-free)
	require.NoFileExists(t, lock)
}

// restless is a client that comes back whenever a prune has the slot.
type restless struct {
	storage

	looks *atomic.Int64
}

func (r restless) Each(ctx context.Context, typ string, visit remote.Visit) error {
	if typ == typLocks && r.looks.Add(1)%3 != 2 {
		return visit(id("a lock"), 1, time.Now())
	}

	return r.storage.Each(ctx, typ, visit)
}

// TestClientComesBack: the wait for clients has one limit, however often they
// come.
func TestClientComesBack(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	SetPollForTesting(t, 10*time.Millisecond, 200*time.Millisecond)
	setForTesting(t, &runTime, 10*time.Second)

	var looks atomic.Int64

	s.wrap(func(next storage) storage { return restless{next, &looks} })

	s.refused(t, prune.ErrFailed, errClients.Error())
	require.Greater(t, looks.Load(), int64(3))
	require.True(t, s.pruneSlot.TryAcquire(1))
	s.pruneSlot.Release(1)
}

// TestStuckUpload: a prune that waits for an upload lets others go first.
func TestStuckUpload(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	s.fill(t, "second", 0)
	s.keep("second", keepTwo)
	SetPollForTesting(t, 20*time.Millisecond, time.Minute)

	reached, proceed := s.block(t, func(r *http.Request) bool {
		return r.Method == http.MethodPost && r.URL.Path == "/data/"+id("stuck")
	})

	var upload sync.WaitGroup

	upload.Go(func() { assert.Equal(t, 200, s.add(t, "data", "stuck")) })
	<-reached

	first := s.inBackground(t.Context(), t, "mine")

	require.Eventually(t, s.isClosed, 20*time.Second, time.Millisecond, "it does not wait for the upload")

	require.NoError(t, ends(t, s.inBackground(t.Context(), t, "second")))
	require.Empty(t, first)

	proceed()
	upload.Wait()
	require.NoError(t, ends(t, first))
}

// TestLockStaysListed: a lock is dead and gone, but not for the list. The run does
// not take the hold again and again without a pause.
func TestLockStaysListed(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	SetPollForTesting(t, 100*time.Millisecond, 450*time.Millisecond)

	var looks atomic.Int64

	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
			if typ != typLocks {
				return next.Each(ctx, typ, visit)
			}

			looks.Add(1)

			return visit(id("a lock"), 1, time.Now().Add(-time.Hour))
		}}
	})

	s.refused(t, prune.ErrFailed, errClients.Error())
	require.Greater(t, looks.Load(), int64(2))
	require.LessOrEqual(t, looks.Load(), int64(10), "two for each pause")
}

// TestLookEnds: a list of locks that takes long does not keep the slot either.
func TestLookEnds(t *testing.T) {
	s := newSite(t, "disk")
	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, _ string, _ remote.Visit, _ storage) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Second):
				return errors.New("nobody ended it")
			}
		}}
	})

	taken, err := s.pruner(t).tryHold(t.Context(), 50*time.Millisecond)
	require.ErrorIs(t, err, errTooLong)
	require.False(t, taken)
	require.False(t, s.isClosed())
}

// TestTooLong: the limit counts from the call, so also while it waits.
func TestTooLong(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	setForTesting(t, &runTime, 100*time.Millisecond)
	require.NoError(t, s.pruneSlot.Acquire(t.Context(), 1))

	s.refused(t, prune.ErrFailed, errTooLong.Error())
	require.Empty(t, s.started(t))
	s.pruneSlot.Release(1)

	var reached atomic.Bool

	s.watch(func(r *http.Request) {
		if s.step() == "check" && strings.HasPrefix(r.URL.Path, "/data/") {
			reached.Store(true)
			await(t, r.Context().Done())
		}
	})

	before := s.backups(t)

	// A slow machine takes longer to get there.
	for limit := 5 * time.Second; !reached.Load(); limit *= 2 {
		require.Less(t, limit, time.Minute, "no check read any data")
		setForTesting(t, &runTime, limit)

		out, err := s.prune(t)
		require.ErrorIs(t, err, prune.ErrFailed)
		require.Contains(t, out, errTooLong.Error())
	}

	s.awaitRelease(t)
	require.Empty(t, s.locks(t))
	require.Equal(t, before, s.backups(t))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, _, err := s.pruner(t).lockTimes(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

// TestStorageHangs: a run ends without a change that hangs. Its hold does not, and
// nobody else has to wait.
func TestStorageHangs(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	s.fill(t, "second", 0)
	s.keep("second", keepTwo)
	setForTesting(t, &drainTime, 100*time.Millisecond)

	hangs, proceed := make(chan struct{}, 1000), make(chan struct{})

	s.watch(func(r *http.Request) {
		if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/snapshots/") {
			hangs <- struct{}{}

			await(t, proceed)
		}
	})

	ctx, leave := context.WithCancel(t.Context())
	running := s.inBackground(ctx, t, "mine")

	<-hangs
	leave()
	require.Error(t, <-running)
	require.Eventually(t, func() bool {
		return strings.Contains(s.journal.String(), errDraining.Error())
	}, 40*time.Second, 10*time.Millisecond)

	require.Equal(t, 503, s.add(t, "data", "x"))
	require.NotContains(t, s.journal.String(), "hold ended")
	s.refused(t, prune.ErrRefused, "409 Conflict")

	_, err := s.pruneWith(t.Context(), t, "second")
	require.NoError(t, err)

	close(proceed)
	s.awaitRelease(t)
	require.Equal(t, 200, s.add(t, "data", "x"))

	_, err = s.prune(t)
	require.NoError(t, err)
}

// TestUndeleted: restic calls it a success when a pack stays.
func TestUndeleted(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)

	restic, err := exec.LookPath("restic")
	require.NoError(t, err)

	// In place of restic prune, which would try for a quarter of an hour.
	at, done := filepath.Join(t.TempDir(), "at"), filepath.Join(t.TempDir(), "done")
	fakes(t, "restic", fmt.Sprintf(`[ "$1" = prune ] || exec '%s' "$@"
echo "$RESTIC_REPOSITORY" >'%s.new'; mv '%[2]s.new' '%[2]s'
until rm '%s' 2>/dev/null; do sleep 0.01; done`, restic, at, done))

	var broken atomic.Bool

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if (r.Method == http.MethodDelete || r.Method == http.MethodPost) && strings.HasPrefix(r.URL.Path, "/data/") && broken.Load() {
			return io.ErrUnexpectedEOF
		}

		return next.Serve(w, r)
	})

	for sent, recovers := range map[string]bool{"b": true, "c": false} {
		running := s.inBackground(t.Context(), t, "mine")
		require.Eventually(t, func() bool { return os.Rename(at, at+".seen") == nil }, 20*time.Second, 10*time.Millisecond)

		repo, err := os.ReadFile(at + ".seen")
		require.NoError(t, err)

		socket, _, _ := strings.Cut(strings.TrimPrefix(string(repo), "rest:http+unix://"), ":")
		client := &http.Client{Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer).DialContext(ctx, "unix", socket)
			},
		}}

		send := func(method, content string) int {
			req, err := http.NewRequestWithContext(t.Context(), method, "http://x/s/mine/data/"+id(content), strings.NewReader(content))
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)
			resp.Body.Close()

			return resp.StatusCode
		}

		broken.Store(true)
		require.Equal(t, 502, send(http.MethodDelete, "a"))
		// restic deletes a pack that it could not store, and stores it again.
		require.Equal(t, 502, send(http.MethodPost, sent))
		require.Equal(t, 403, send(http.MethodDelete, sent))
		broken.Store(false)
		require.Equal(t, 200, send(http.MethodPost, sent))

		if recovers {
			require.Equal(t, 200, send(http.MethodDelete, "a"))
		}

		require.NoError(t, os.WriteFile(done, nil, 0o600))

		err = <-running
		if recovers {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, s.journal.String(), errDeletes.Error()+": 1 files")
			require.Zero(t, testutil.ToFloat64(s.metrics.pruned.WithLabelValues("n", "s", "mine")))
		}
	}
}

// TestDeleteNotAsked: a delete that failed ahead of the storage counts as well.
func TestDeleteNotAsked(t *testing.T) {
	s := newPruneSite(t, "rclone")
	s.fill(t, "mine", 0)
	require.Equal(t, 200, s.add(t, "data", "no pack"))

	var asked, failed atomic.Bool

	s.wrap(func(next storage) storage {
		return between{next, func(w http.ResponseWriter, r *http.Request, next storage) error {
			// The look for the config that precedes the delete.
			if asked.Load() && r.Method == http.MethodHead && failed.CompareAndSwap(false, true) {
				w.WriteHeader(http.StatusNotFound)

				return nil
			}

			return next.Serve(w, r)
		}}
	})
	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
			// The server lists the index ahead of the first pack that goes.
			defer asked.Store(typ == "index" && s.step() == "prune" && strings.Contains(string(debug.Stack()), "mayChange"))

			return next.Each(ctx, typ, visit)
		}}
	})

	out, err := s.prune(t)
	require.True(t, failed.Load())
	require.FileExists(t, s.file("data", id("no pack")))
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, errDeletes.Error())
}

// TestTooMany: a client cannot fill the memory of the server.
func TestTooMany(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 30*time.Hour, 0)
	setForTesting(t, &maxSnapshots, 100)
	s.refused(t, prune.ErrFailed, errTooMany.Error())
	require.Len(t, s.started(t), 2)

	s.wrap(func(next storage) storage { return endless{next} })

	// It has to remove some dead locks to get to the others.
	live, dead, err := s.pruner(t).lockTimes(t.Context())
	require.NoError(t, err)
	require.Positive(t, live)
	require.Len(t, dead, maxArrivals)

	// Without a list by restic, for which the server has no limit.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	require.ErrorIs(t, s.pruner(t).checkDates(ctx, "/nowhere"), errTooMany)
	require.Empty(t, s.started(t))
}

// endless has more old objects than anyone may hold.
type endless struct{ storage }

func (endless) Each(_ context.Context, _ string, visit remote.Visit) error {
	for i := range 2 * maxArrivals {
		if err := visit(strconv.Itoa(i), 1, time.Unix(1, 0)); err != nil {
			return err
		}
	}

	return nil
}

// TestOOMScore: restic tells the kernel to prefer it if memory runs out, and the
// server goes on without it.
func TestOOMScore(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc")
	}

	s := newPruneSite(t, "disk")
	src := s.fill(t, "mine", fiveAges...)

	var (
		once  sync.Once
		score atomic.Value
	)

	s.watch(func(r *http.Request) {
		if s.step() != "check" || !strings.HasPrefix(r.URL.Path, "/data/") {
			return
		}

		// restic reads several at a time, also while it dies.
		once.Do(func() {
			pid, pidErr := s.pid()
			text, readErr := os.ReadFile(fmt.Sprintf("/proc/%d/oom_score_adj", pid))
			score.Store(string(text))
			assert.NoError(t, errors.Join(pidErr, readErr, s.kill()))
		})
	})

	before := s.backups(t)
	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, "restic check: signal: killed")
	require.Equal(t, "1000\n", score.Load())
	require.Equal(t, before, s.backups(t))
	require.Empty(t, s.locks(t), "it keeps every client out")
	require.NoError(t, ends(t, s.backup(t.Context(), t, s.url, src)))

	// What it had in its cache goes too, and only that.
	cache := os.Getenv("RESTIC_CACHE_DIR")
	left := func() []string {
		entries, err := os.ReadDir(cache)
		require.NoError(t, err)

		names := []string{}
		for _, e := range entries {
			names = append(names, e.Name())
		}

		return names
	}
	of := func(name string) bool { return strings.HasPrefix(name, "restic-check-cache-") }
	require.NoError(t, os.Mkdir(filepath.Join(cache, "other"), 0o700))
	was := left()
	require.True(t, slices.ContainsFunc(was, of))

	_, err = s.prune(t)
	require.NoError(t, err)
	require.Equal(t, slices.DeleteFunc(was, of), left())
}

// keeper is a body that keeps the memory it was read into.
type keeper struct {
	io.Reader

	into *[]byte
}

func (k keeper) Read(p []byte) (int, error) {
	if *k.into == nil {
		*k.into = p
	}

	return k.Reader.Read(p)
}

func (keeper) Close() error { return nil }

func TestPasswordWiped(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)

	password := strings.Repeat("geheim", 600)

	var memory []byte

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/s/mine/?prune=true", keeper{strings.NewReader(password), &memory})
	s.handler.ServeHTTP(httptest.NewRecorder(), req)

	require.Contains(t, s.journal.String(), "prune asked for")
	require.GreaterOrEqual(t, len(memory), len(password))
	require.Equal(t, make([]byte, len(password)), memory[:len(password)])
}

// TestHold: nothing gets added during a prune, or while it waits for uploads. An
// upload whose client is gone counts until the storage is done.
func TestHold(t *testing.T) {
	eachBackendSlow(t, func(t *testing.T, backend string) {
		s := newPruneSite(t, backend)
		s.fill(t, "mine", fiveAges...)

		uploading, land := make(chan struct{}), make(chan struct{})
		checking, proceed := make(chan struct{}, 1000), make(chan struct{})

		s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
			if r.Method == http.MethodPost && r.URL.Path == "/data/"+id("running") {
				close(uploading)
				await(t, land)
			}

			return next.Serve(w, r)
		})
		s.watch(func(r *http.Request) {
			if s.step() == "check" && strings.HasPrefix(r.URL.Path, "/data/") {
				checking <- struct{}{}

				await(t, proceed)
			}
		})

		conn, err := net.Dial("tcp", s.addr)
		require.NoError(t, err)
		_, err = io.WriteString(conn, post("data", id("running"), length(7), "running"))
		require.NoError(t, err)
		<-uploading
		conn.Close()

		refused := func() {
			t.Helper()

			before := s.mine(t)

			for _, path := range []string{"data/" + id("x"), "index/" + id("x"), "snapshots/" + id("x"), "keys/" + id("x"), "locks/" + id("x"), "config", "?create=true"} {
				count := testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "held"))
				require.Equal(t, 503, first(s.do(t, http.MethodPost, "/s/mine/"+path, "x")), path)
				require.InDelta(t, count+1, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "held")), 0, path)
			}

			require.Equal(t, before, s.mine(t))

			require.Equal(t, 200, first(s.do(t, http.MethodDelete, "/s/mine/locks/"+id("x"), "")))
			require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/config", "")))
		}
		// restic would think that it may begin.
		noLock := func() {
			t.Helper()
			require.Equal(t, 503, first(s.do(t, http.MethodGet, "/s/mine/locks/", "")))
		}

		// This one leaves before it has the hold.
		ctx, leave := context.WithCancel(t.Context())
		waiting := s.inBackground(ctx, t, "mine")
		require.Eventually(t, func() bool { return s.isClosed() }, 10*time.Second, time.Millisecond)
		refused()
		noLock()
		leave()
		require.Error(t, <-waiting)
		require.Eventually(t, func() bool { return !s.isClosed() }, 10*time.Second, time.Millisecond)
		s.awaitRelease(t)
		require.Empty(t, s.started(t))

		done := s.inBackground(t.Context(), t, "mine")
		require.Eventually(t, func() bool { return s.isClosed() }, 10*time.Second, time.Millisecond)
		refused()
		require.Empty(t, s.started(t))
		require.NoFileExists(t, s.file("data", id("running")))
		close(land)
		<-checking
		require.FileExists(t, s.file("data", id("running")))
		refused()

		code, list := s.do(t, http.MethodGet, "/s/mine/locks/", "")
		require.Equal(t, 200, code)
		require.Contains(t, list, filepath.Base(s.locks(t)[0]))
		s.hide(func(typ, _ string) bool { return typ == typLocks })
		noLock()

		close(proceed)
		require.NoError(t, <-done)
		require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/locks/", "")))
		require.Equal(t, 200, s.add(t, "data", "x"))
	})
}

// isClosed says whether a prune has the hold on "mine" or waits for it.
func (s *site) isClosed() bool {
	w := s.store.writesTo("mine")
	if !w.uploads.TryAcquire(1) {
		return true
	}

	w.uploads.Release(1)

	return false
}

// awaitRelease returns when no prune of "mine" is left.
func (s *site) awaitRelease(t *testing.T) {
	t.Helper()

	w := s.store.writesTo("mine")
	require.Eventually(t, func() bool {
		if !w.pruning.TryLock() {
			return false
		}

		w.pruning.Unlock()

		return !s.isClosed()
	}, 40*time.Second, 10*time.Millisecond)
}

// TestStopped: whoever leaves, client or server, ends the run. It leaves no lock,
// nobody can add before restic is gone, and the next run goes through.
func TestStopped(t *testing.T) {
	start := newPruneSite(t, "disk")
	start.fill(t, "mine", fiveAges...)

	for _, tt := range []struct {
		name  string
		match func(*http.Request, string) bool
		steps int
	}{
		{"check", func(r *http.Request, step string) bool {
			return step == "check" && strings.HasPrefix(r.URL.Path, "/data/")
		}, 4},
		{"forget", func(r *http.Request, _ string) bool {
			return r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/snapshots/")
		}, 5},
		{"between forget and prune", func(r *http.Request, step string) bool {
			// The last that restic does is to remove its lock.
			return step == "forget" && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/locks/")
		}, 5},
		{"prune", func(r *http.Request, step string) bool {
			return step == "prune" && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/data/")
		}, 6},
	} {
		for _, who := range []string{"client", "server"} {
			t.Run(tt.name+", "+who, func(t *testing.T) {
				if testing.Short() && tt.name != "prune" {
					t.Skip("the last step has all of it")
				}

				s := start.copy(t, "disk")

				keep := s.snapshots(t)[3:]
				ctx, leave := context.WithCancel(t.Context())
				reason := errGone

				if who == "server" {
					leave = func() { close(s.stop) }
					reason = errStopping
				}

				var stopped, late atomic.Int64

				stop := sync.OnceFunc(func() {
					leave()
					// Until the server has noticed, or restic could be done before.
					<-time.After(300 * time.Millisecond)
					stopped.Store(1)
				})

				s.watch(func(r *http.Request) {
					if stopped.Load() == 1 && r.Method == http.MethodDelete && !s.isClosed() {
						late.Add(1)
					}

					if tt.match(r, s.step()) {
						stop()
					}
				})

				_, err := s.pruneWith(ctx, t, "mine")
				require.Error(t, err)
				s.awaitRelease(t)

				require.Contains(t, s.journal.String(), reason.Error())
				require.Zero(t, late.Load(), "deleted without a hold")
				require.Len(t, s.started(t), tt.steps)
				require.Empty(t, s.locks(t))
				require.Subset(t, s.snapshots(t), keep)
				s.must(t, "mine", "check", "--read-data")

				if who == "client" {
					s.watch(func(*http.Request) {})

					_, err = s.prune(t)
					require.NoError(t, err)
					require.ElementsMatch(t, keep, s.snapshots(t))
				}
			})
		}
	}
}

// TestStreamBreaks: restic must not die of a client that is gone or does not
// read.
func TestStreamBreaks(t *testing.T) {
	rec := httptest.NewRecorder()
	ended := 0
	out := &stream{w: rec, conn: http.NewResponseController(rec), gone: func() { ended++ }}

	// A recorder has no deadline, which is as good as a broken connection.
	for range 2 {
		n, err := out.Write([]byte("text"))
		require.NoError(t, err)
		require.Equal(t, 4, n)
	}

	require.Equal(t, 1, ended)
	require.Equal(t, "text", rec.Body.String(), "nothing after a failure")
}

func (s *pruneSite) lines() []string {
	log, _ := os.ReadFile(s.restics)

	return strings.Split(strings.TrimSpace(string(log)), "\n")
}

// step returns the command of the restic that a prune started last.
func (s *pruneSite) step() string {
	_, step := s.last()

	return step
}

// last returns the PID and the command of the restic that a prune started last.
func (s *pruneSite) last() (pid int, command string) {
	lines := s.lines()
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 2 {
		return 0, ""
	}

	pid, _ = strconv.Atoi(fields[0])

	return pid, fields[1]
}

// kill kills the restic that a prune started last.
func (s *pruneSite) kill() error {
	pid, err := s.pid()
	if err != nil {
		return err
	}

	return syscall.Kill(pid, syscall.SIGKILL)
}

// pid returns the PID of the restic that a prune started last. 0 would stand for
// the tests themselves.
func (s *pruneSite) pid() (int, error) {
	pid, _ := s.last()
	if pid <= 0 {
		return 0, fmt.Errorf("no PID in %q", s.lines())
	}

	return pid, nil
}

// childEnv makes the test binary a server that prunes "mine" in this store, for
// TestKill to kill.
const childEnv = "PRUNE_TEST_STORE"

// pruneChild kills itself and restic ahead of the nth write, or says how many
// there were.
func pruneChild(store string) error {
	kill, err := strconv.ParseInt(os.Getenv("PRUNE_TEST_KILL"), 10, 64)
	if err != nil {
		return err
	}

	s, err := New(&config.Config{StateDir: os.Getenv("PRUNE_TEST_STATE"), Tailnets: map[string]*config.Tailnet{"n": {
		Cap: testCap, Stores: map[string]*config.Store{"s": {Path: store, Prune: map[string]*config.Prune{"mine": {Keep: []string{keepTwo}}}}},
	}}}, prometheus.NewRegistry(), slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if err != nil {
		return err
	}

	var writes atomic.Int64

	restics := &pruneSite{restics: os.Getenv("PRUNE_TEST_RESTICS")}
	st := s.stores["n"]["s"]
	open := st.open
	st.open = func(repo string, appendOnly bool) (storage, error) {
		next, err := open(repo, appendOnly)

		return watched{next, func(r *http.Request) {
			if r.Method != http.MethodPost && r.Method != http.MethodDelete || writes.Add(1) != kill {
				return
			}

			if err := restics.kill(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}

			syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}}, err
	}

	tn := &tailnet{}
	tn.grant(`{"action":["prune"],"repo":["s/mine"]}`)

	h, err := s.Node("n", tn)
	if err != nil {
		return err
	}

	srv := httptest.NewServer(h)
	defer srv.Close()

	err = prune.Ask(context.Background(), srv.URL+"/s/mine", []byte("geheim"), os.Stderr)
	fmt.Println(writes.Load())

	return err
}

// TestKill kills the server with all it started ahead of each write to the
// repository. What a rule keeps is whole at once, and the next run goes through.
func TestKill(t *testing.T) {
	start := newPruneSite(t, "disk")
	start.fill(t, "mine", fiveAges...)

	keep := start.snapshots(t)[3:]

	// kill returns the site, the number of writes that the prune got to, and
	// whether it was killed at the nth.
	kill := func(t *testing.T, n int64) (*pruneSite, int64, bool) {
		t.Helper()

		s := start.copy(t, "disk")

		cmd := exec.CommandContext(t.Context(), os.Args[0])
		cmd.Env = append(
			os.Environ(), childEnv+"="+filepath.Join(s.root, "s"), "PRUNE_TEST_RESTICS="+s.restics,
			"PRUNE_TEST_STATE="+s.conf.StateDir,
			fmt.Sprintf("PRUNE_TEST_KILL=%d", n), "RUNTIME_DIRECTORY="+runDir(t),
		)
		cmd.Stderr = t.Output()

		out, err := cmd.Output()
		if err != nil {
			require.Equal(t, syscall.SIGKILL, cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())

			return s, 0, true
		}

		writes, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		require.NoError(t, err)

		return s, writes, false
	}

	s, writes, killed := kill(t, 0)
	require.False(t, killed)
	require.ElementsMatch(t, keep, s.snapshots(t))

	at := []int64{writes / 2, writes - 1}
	if !testing.Short() {
		at = nil
		for n := range writes {
			at = append(at, n+1)
		}
	}

	for _, n := range at {
		t.Run(strconv.FormatInt(n, 10), func(t *testing.T) {
			s, _, killed := kill(t, n)
			if !killed {
				// How restic packs is up to chance.
				require.Greater(t, n, writes-3)
				t.Skip("it was done before")
			}

			require.Subset(t, s.snapshots(t), keep)
			s.must(t, "mine", "check", "--read-data", "--no-lock")

			next, err := New(s.conf, prometheus.NewRegistry(), s.log)
			require.NoError(t, err)

			var watcher sync.WaitGroup

			ctx, stop := context.WithCancel(t.Context())
			watcher.Go(func() { next.watchArrivals(ctx, "n", "s") })

			free := assert.Eventually(t, func() bool { return len(s.locks(t)) == 0 }, 20*time.Second, time.Millisecond, "it keeps every client out")

			stop()
			watcher.Wait()
			require.True(t, free)

			h, err := next.Node("n", s.tailnet)
			require.NoError(t, err)

			srv := httptest.NewServer(h)
			defer srv.Close()

			s.url = srv.URL
			_, err = s.prune(t)
			require.NoError(t, err)
			require.ElementsMatch(t, keep, s.snapshots(t))
			s.must(t, "mine", "check", "--read-data")
		})
	}
}

// TestBadID: restic would take the ID for a path in its cache, so no other restic
// may run before the look at it.
func TestBadID(t *testing.T) {
	good := id("a")
	require.True(t, isID(good))

	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)

	before := s.backups(t)

	for _, bad := range []string{"", ".", "..", "../" + good, good[3:] + "/..", "/" + good, good + "/", good[1:], good + "a", strings.ToUpper(good), "x" + good[1:]} {
		require.False(t, isID(bad), bad)
		fakes(t, "restic", fmt.Sprintf("echo \"$$ $*\" >>'%s'\necho '{\"version\":2,\"id\":\"%s\"}'", s.restics, bad))
		s.refused(t, prune.ErrFailed, errID.Error())
		require.Equal(t, []string{"cat config --no-cache --no-lock"}, s.started(t))
	}

	require.Equal(t, before, s.backups(t))
}

// TestForgedID does so with the real restic, and files of others in reach.
func TestForgedID(t *testing.T) {
	bin := os.Getenv("FORGE_BIN")
	if bin == "" {
		t.Skip("no FORGE_BIN")
	}

	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)

	cache := os.Getenv("RESTIC_CACHE_DIR")
	other := filepath.Join(filepath.Dir(cache), "other", "index", "ab", id("other"))
	require.NoError(t, os.MkdirAll(filepath.Dir(other), 0o700))
	require.NoError(t, os.WriteFile(other, nil, 0o600))

	cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestForge$")
	cmd.Env = append(os.Environ(), "RESTIC_PASSWORD=geheim", "FORGE_REPO="+s.dir("mine"), "FORGE_STEP=id", "FORGE_ID=../other")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))

	s.refused(t, prune.ErrFailed, errID.Error())
	require.Len(t, s.started(t), 1)
	require.FileExists(t, other)
	require.NoDirExists(t, cache)
}

// TestForgedIndex: a client adds packs, and an index that says they hold what the
// good ones do. bench/forged_index.sh builds what makes them.
func TestForgedIndex(t *testing.T) {
	bin := os.Getenv("FORGE_BIN")
	if bin == "" {
		t.Skip("no FORGE_BIN")
	}

	for _, kind := range []string{"junk", "header", "valid"} {
		t.Run(kind, func(t *testing.T) {
			s := newPruneSite(t, "disk")
			src := s.fill(t, "mine", fiveAges...)
			before := s.backups(t)

			for _, step := range []string{"packs", "index"} {
				cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestForge$")
				cmd.Env = append(
					os.Environ(), "RESTIC_PASSWORD=geheim", "FORGE_REPO="+s.dir("mine"),
					"FORGE_LIST="+filepath.Join(s.root, "forged"), "FORGE_KIND="+kind, "FORGE_STEP="+step,
				)
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, string(out))
			}

			forged := s.backups(t)
			require.Greater(t, len(forged), len(before))

			out, err := s.prune(t)
			if kind == "header" {
				require.ErrorIs(t, err, prune.ErrFailed)
				require.Contains(t, out, "restic check: exit status")
				require.Equal(t, forged, s.backups(t))
			} else {
				require.NoError(t, err)
				require.Len(t, s.snapshots(t), 2)
			}

			s.restores(t, src)
		})
	}
}
