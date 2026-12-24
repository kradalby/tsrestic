package serve

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	_ "github.com/rclone/rclone/backend/alias"
	_ "github.com/rclone/rclone/backend/local"
	rclone "github.com/rclone/rclone/fs/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tailcfg"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/remote"
)

const testCap = "example.com/cap/tsrestic"

// tailnet is a stand-in for the LocalClient of a node.
type tailnet struct {
	mu     sync.Mutex
	caps   tailcfg.PeerCapMap
	err    error
	nobody bool
	status *ipnstate.Status
}

func (f *tailnet) WhoIs(context.Context, string) (*apitype.WhoIsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.nobody || f.err != nil {
		return nil, f.err
	}

	return &apitype.WhoIsResponse{
		Node:        &tailcfg.Node{Name: "client.example.ts.net."},
		UserProfile: &tailcfg.UserProfile{LoginName: "tagged-devices"},
		CapMap:      f.caps,
	}, nil
}

func (f *tailnet) StatusWithoutPeers(context.Context) (*ipnstate.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.status, f.err
}

func (f *tailnet) grant(values ...tailcfg.RawMessage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.caps = tailcfg.PeerCapMap{testCap: values}
}

// site is a running server in tailnet "n". Its store "s" has the repository
// "mine", which the caller may use, and "other", which it may not. Nor may it use
// "mine" of the store "side".
type site struct {
	*Server

	store   *store
	tailnet *tailnet
	handler http.Handler
	url     string
	addr    string
	// root holds the directories of the stores.
	root string
	// open is that of store. A test changes it while the server runs.
	open atomic.Pointer[func(string, bool) (storage, error)]
}

type option func(*config.Config)

func newSite(t *testing.T, backend string, opts ...option) *site {
	t.Helper()

	root := t.TempDir()
	for _, repo := range []string{"s/mine", "s/other", "side/mine"} {
		for _, dir := range []string{"data", "index", "keys", "locks", "snapshots"} {
			require.NoError(t, os.MkdirAll(filepath.Join(root, repo, dir), 0o700))
		}

		require.NoError(t, os.WriteFile(filepath.Join(root, repo, "config"), []byte("config of "+repo), 0o600))
	}

	stores := map[string]*config.Store{}

	for _, name := range []string{"s", "side"} {
		dir := filepath.Join(root, name)
		if backend == "rclone" {
			stores[name] = &config.Store{Rclone: addRemote("alias", dir)}

			continue
		}

		require.NoError(t, os.WriteFile(filepath.Join(dir, marker), nil, 0o600))

		stores[name] = &config.Store{Path: dir}
	}

	conf := &config.Config{StateDir: t.TempDir(), Tailnets: map[string]*config.Tailnet{
		"n": {Hostname: "n", Cap: testCap, Stores: stores},
	}}
	for _, opt := range opts {
		opt(conf)
	}

	s, err := New(conf, prometheus.NewRegistry(), slog.New(slog.NewTextHandler(t.Output(), nil)))
	require.NoError(t, err)

	tn := &tailnet{}
	tn.grant(`{"action":["read","append"],"repo":["s/mine","s/missing"]}`)

	h, err := s.Node("n", tn)
	require.NoError(t, err)

	st := &site{Server: s, store: s.stores["n"]["s"], tailnet: tn, handler: h, root: root}
	open := st.store.open
	st.open.Store(&open)
	st.store.open = func(repo string, appendOnly bool) (storage, error) { return (*st.open.Load())(repo, appendOnly) }

	srv := httptest.NewUnstartedServer(nil)
	srv.Config = httpServer(h, s.log)
	srv.Start()
	t.Cleanup(srv.Close)

	st.url, st.addr = srv.URL, srv.Listener.Addr().String()

	return st
}

func eachBackend(t *testing.T, f func(t *testing.T, backend string)) {
	t.Helper()

	for _, backend := range []string{"disk", "rclone"} {
		t.Run(backend, func(t *testing.T) { f(t, backend) })
	}
}

// TestMain gives rclone a configuration, which it has one of per process.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "serve")
	if err != nil {
		panic(err)
	}

	conf := filepath.Join(dir, "rclone.conf")
	if err := errors.Join(os.WriteFile(conf, nil, 0o600), remote.Setup(conf, nil, slog.New(slog.DiscardHandler))); err != nil {
		panic(err)
	}

	code := m.Run()

	os.RemoveAll(dir)
	os.Exit(code)
}

var sections atomic.Int64

// addRemote gives rclone a remote and returns its name.
func addRemote(typ, target string) string {
	name := fmt.Sprintf("s%d", sections.Add(1))
	rclone.FileSetValue(name, "type", typ)
	rclone.FileSetValue(name, "remote", target)

	return name + ":"
}

// between is a storage with a test before it.
type between struct {
	storage

	serve func(w http.ResponseWriter, r *http.Request, next storage) error
}

func (b between) Serve(w http.ResponseWriter, r *http.Request) error { return b.serve(w, r, b.storage) }

// intercept puts serve before every repository of "s".
func (s *site) intercept(serve func(w http.ResponseWriter, r *http.Request, next storage) error) {
	s.wrap(func(next storage) storage { return between{next, serve} })
}

func (s *site) wrap(f func(storage) storage) {
	open := *s.open.Load()
	wrapped := func(repo string, appendOnly bool) (storage, error) {
		st, err := open(repo, appendOnly)

		return f(st), err
	}
	s.open.Store(&wrapped)
}

func unixClient(socket string) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", socket)
	}}}
}

func id(content string) string {
	sum := sha256.Sum256([]byte(content))

	return hex.EncodeToString(sum[:])
}

// do sends a request that a well-behaved client could send.
func (s *site) do(tb testing.TB, method, path, body string) (int, string) {
	tb.Helper()

	req, err := http.NewRequestWithContext(tb.Context(), method, s.url+path, bytes.NewReader([]byte(body)))
	require.NoError(tb, err)
	req.Header.Set("Accept", listV2)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(tb, err)
	defer resp.Body.Close()

	got, err := io.ReadAll(resp.Body)
	require.NoError(tb, err)

	return resp.StatusCode, string(got)
}

// add uploads an object and returns the status.
func (s *site) add(tb testing.TB, typ, content string) int {
	tb.Helper()

	code, _ := s.do(tb, http.MethodPost, "/s/mine/"+typ+"/"+id(content), content)

	return code
}

// raw sends the bytes as they are and returns the status, or 0 without one.
func (s *site) raw(tb testing.TB, request string) int {
	tb.Helper()

	conn, err := net.Dial("tcp", s.addr)
	require.NoError(tb, err)
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(20 * time.Second))

	if _, err := io.WriteString(conn, request); err != nil {
		return 0
	}

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()

	return resp.StatusCode
}

func (s *site) file(typ, name string) string {
	dir := filepath.Join(s.root, "s", "mine", typ)
	if typ == "data" {
		dir = filepath.Join(dir, name[:2])
	}

	return filepath.Join(dir, name)
}

// tree returns every file with its content and time.
func (s *site) tree(tb testing.TB) map[string]string {
	tb.Helper()

	files := map[string]string{}

	require.NoError(tb, filepath.WalkDir(s.root, func(path string, d fs.DirEntry, err error) error {
		// A lock or a part of an upload can go while this looks.
		if errors.Is(err, fs.ErrNotExist) || d.IsDir() {
			return nil
		}

		st, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}

		require.NoError(tb, err)

		content, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}

		require.NoError(tb, err)

		rel, err := filepath.Rel(s.root, path)
		require.NoError(tb, err)
		files[rel] = fmt.Sprintf("%s %q", st.ModTime(), content)

		return nil
	}))

	return files
}

func runRestic(t *testing.T, repo string, args ...string) (string, error) {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "restic", args...)
	cmd.Env = append(os.Environ(), "RESTIC_PASSWORD=geheim", "RESTIC_REPOSITORY="+repo, "RESTIC_CACHE_DIR="+t.TempDir())
	out, err := cmd.CombinedOutput()
	t.Logf("restic %v: %v\n%s", args, err, out)

	return string(out), err
}

// TestRestic uses the real client for a day in the life of a repository.
func TestRestic(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		dir := filepath.Join(s.root, "s", "mine")

		restic := func(repo string, args ...string) (string, error) { return runRestic(t, repo, args...) }
		remote := "rest:" + s.url + "/s/mine/"

		require.NoError(t, os.RemoveAll(dir))
		_, err := restic(remote, "init")
		require.NoError(t, err)

		before := s.tree(t)

		src := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(src, "file"), bytes.Repeat([]byte("0123456789abcdef"), 1<<20), 0o600))

		for range 2 {
			_, err = restic(remote, "backup", src)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(src, "new"), []byte("new"), 0o600))
		}

		for _, args := range [][]string{{"snapshots"}, {"check", "--read-data"}, {"unlock"}} {
			_, err = restic(remote, args...)
			require.NoError(t, err)
		}

		target := t.TempDir()
		_, err = restic(remote, "restore", "latest", "--target", target, "--verify")
		require.NoError(t, err)

		want, err := os.ReadFile(filepath.Join(src, "file"))
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(target, src, "file"))
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, got))

		full := s.tree(t)
		out, err := restic(remote, "forget", "--keep-last", "1", "--prune")
		require.Error(t, err)
		require.Contains(t, out, "403")

		require.Equal(t, full, s.tree(t))

		for name, content := range before {
			require.Equal(t, content, full[name])
		}

		out, err = restic(dir, "snapshots")
		require.NoError(t, err)
		require.Contains(t, out, "2 snapshots")
		_, err = restic(dir, "check", "--read-data")
		require.NoError(t, err)
	})
}

// TestInit uses the real client to create a repository, which works once.
func TestInit(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		repo := "rest:" + s.url + "/s/missing/"
		before := s.tree(t)

		out, err := runRestic(t, repo, "backup", t.TempDir())
		require.Error(t, err)
		require.Contains(t, out, "repository does not exist")
		require.Equal(t, before, s.tree(t))
		require.NoDirExists(t, filepath.Join(s.root, "s", "missing"))

		_, err = runRestic(t, repo, "init")
		require.NoError(t, err)

		before = s.tree(t)

		out, err = runRestic(t, repo, "init")
		require.Error(t, err)
		require.Contains(t, out, "config file already exists")

		password := filepath.Join(t.TempDir(), "password")
		require.NoError(t, os.WriteFile(password, []byte("second"), 0o600))
		out, err = runRestic(t, repo, "key", "add", "--new-password-file", password)
		require.Error(t, err)
		require.Contains(t, out, "403 Forbidden")

		require.Equal(t, before, s.tree(t))
	})
}

// TestNoState: what an upload leaves is in the repository and nowhere else.
func TestNoState(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		for _, typ := range []string{"data", "index", "locks", "snapshots"} {
			require.Equal(t, 200, s.add(t, typ, "x"), typ)
		}

		left, err := os.ReadDir(s.conf.StateDir)
		require.NoError(t, err)
		require.Empty(t, left)
	})
}

// TestLocalSocket opens the socket as Run does.
func TestLocalSocket(t *testing.T) {
	s := newSite(t, "disk")
	run, err := os.MkdirTemp("", "r")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(run) })

	require.Equal(t, 200, s.add(t, "snapshots", "x"))

	s.conf.LocalSocket = filepath.Join(run, "local.sock")
	s.conf.Tailnets = nil
	s.limits.total = maxConns // clients must not keep a prune out

	for range 2 { // the second start finds what a killed one leaves
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()

		client := unixClient(s.conf.LocalSocket)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			resp, err := client.Get("http://x/n/s/other/config")
			require.NoError(c, err)
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			require.NoError(c, err)
			require.Equal(c, "config of s/other", string(got))
		}, 10*time.Second, 10*time.Millisecond)

		st, err := os.Stat(s.conf.LocalSocket)
		require.NoError(t, err)
		require.Equal(t, fs.FileMode(0o660), st.Mode().Perm())

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			resp, err := client.Get("http://x/metrics")
			require.NoError(c, err)
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			require.NoError(c, err)
			require.Contains(c, string(got), `tsrestic_snapshot_arrival_timestamp_seconds{repo="mine",store="s",tailnet="n"}`)
		}, 10*time.Second, 10*time.Millisecond)

		// The server does not wait for the end of a prune.
		held, err := client.Post("http://x/-/hold/n/s/mine", "", nil)
		require.NoError(t, err)
		require.Equal(t, 200, held.StatusCode)

		client.CloseIdleConnections()
		cancel()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(stopTime / 2):
			t.Fatal("waits for a hold")
		}

		_, err = io.Copy(io.Discard, held.Body)
		require.NoError(t, err)
		held.Body.Close()

		ln, err := net.Listen("unix", s.conf.LocalSocket)
		require.NoError(t, err)
		ln.(*net.UnixListener).SetUnlinkOnClose(false)
		require.ErrorIs(t, s.Run(t.Context()), errNotStale, "somebody listens")
		ln.Close()

		// Not asked is not refused.
		require.ErrorIs(t, removeStale(ctx, s.conf.LocalSocket), context.Canceled)
		require.FileExists(t, s.conf.LocalSocket)
	}

	// Configured by mistake.
	s.conf.LocalSocket = filepath.Join(s.root, "s", "mine", "config")
	require.ErrorIs(t, s.Run(t.Context()), errNotStale)
	require.FileExists(t, s.conf.LocalSocket)
}

// TestStartFails has a tailnet whose key is missing. Nothing may answer then.
func TestStartFails(t *testing.T) {
	s := newSite(t, "disk")
	run, err := os.MkdirTemp("", "r")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(run) })

	s.conf.LocalSocket = filepath.Join(run, "local.sock")
	s.conf.Tailnets["n"].AuthKeyFile = filepath.Join(run, "missing")

	require.ErrorIs(t, s.Run(t.Context()), fs.ErrNotExist)
	_, err = net.Dial("unix", s.conf.LocalSocket)
	require.Error(t, err)
}
