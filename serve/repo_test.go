package serve

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/config"
)

// TestSecondLine: the storage refuses too what the method table lets nobody do.
func TestSecondLine(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, s.add(t, "data", "x"))

		for _, method := range []string{http.MethodPost, http.MethodDelete} {
			req := target{typ: "data", id: id("x")}.request(method)
			req.Body, req.ContentLength = io.NopCloser(strings.NewReader("x")), 1

			mine, err := s.store.repository("mine", false)
			require.NoError(t, err)

			var res result
			require.NoError(t, mine.storage.Serve(&res, req))
			require.Equal(t, 403, res.status(), method)
			require.FileExists(t, s.file("data", id("x")))
		}
	})
}

// TestLoginFails: a cloud that is away stops nothing on disk, and comes back
// without a restart.
func TestLoginFails(t *testing.T) {
	var away atomic.Bool

	away.Store(true)

	target := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(target, "mine"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(target, "mine", "config"), []byte("in the cloud"), 0o600))

	fs.Register(&fs.RegInfo{
		Name: "away",
		NewFs: func(ctx context.Context, _, _ string, _ configmap.Mapper) (fs.Fs, error) {
			if away.Load() {
				return nil, errors.New("no network")
			}

			return fs.NewFs(ctx, target)
		},
	})

	s := newSite(t, "disk", func(c *config.Config) {
		c.Tailnets["cloud"] = &config.Tailnet{
			Hostname: "cloud", Cap: testCap, Stores: map[string]*config.Store{"s": {Rclone: addRemote("away", "")}},
		}
	})

	cloud := &tailnet{}
	cloud.grant(`{"action":["read","append"],"repo":["s/mine"]}`)
	h, err := s.Node("cloud", cloud)
	require.NoError(t, err)

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	there := &site{url: srv.URL}

	require.Equal(t, 503, first(there.do(t, http.MethodGet, "/s/mine/config", "")))
	require.Equal(t, 503, first(there.do(t, http.MethodGet, "/s/mine/data/", "")))
	require.Equal(t, 503, first(there.do(t, http.MethodDelete, "/s/mine/locks/"+id("x"), "")))
	require.Equal(t, 503, there.add(t, "data", "x"))
	require.Equal(t, 503, first(there.do(t, http.MethodPost, "/s/mine/?create=true", "")))
	require.InDelta(t, 5, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("cloud", "unmounted")), 0)
	require.Equal(t, 200, s.add(t, "data", "x"))

	away.Store(false)

	code, got := there.do(t, http.MethodGet, "/s/mine/config", "")
	require.Equal(t, 200, code)
	require.Equal(t, "in the cloud", got)
	require.Equal(t, 200, there.add(t, "data", "x"))
}

// TestUnmounted: without the marker nothing passes for missing, or a client
// would start anew on the disk below. It comes back without a restart.
func TestUnmounted(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "locks", "a lock"))
	require.NoError(t, os.Remove(filepath.Join(s.root, "s", marker)))

	s.tailnet.grant(`{"action":["read","append"],"repo":["*/mine","s/missing"]}`)

	before := s.tree(t)

	for _, repo := range []string{"mine", "missing"} {
		for _, request := range []string{
			"GET config", "HEAD config", "GET snapshots/", "GET locks/" + id("a lock"), "DELETE locks/" + id("a lock"), "POST data/" + id("x"),
			"POST ?create=true", "POST keys/" + id("x"), "POST config",
		} {
			method, path, _ := strings.Cut(request, " ")
			require.Equal(t, 503, first(s.do(t, method, "/s/"+repo+"/"+path, "x")), request)
		}
	}

	require.InDelta(t, 18, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "unmounted")), 0)
	require.Equal(t, before, s.tree(t))
	require.NoDirExists(t, filepath.Join(s.root, "s", "missing"))
	require.Equal(t, 200, first(s.do(t, http.MethodGet, "/side/mine/config", "")), "the other store")

	require.NoError(t, os.WriteFile(filepath.Join(s.root, "s", marker), nil, 0o600))
	require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/config", "")))
	require.Equal(t, 200, s.add(t, "data", "x"))
}

// TestNoRepository: a read of what is not there says so, and leaves nothing
// behind, on disk or in memory.
func TestNoRepository(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		// A cloud has no directories to miss.
		list := 404
		if backend == "rclone" {
			list = 200
		}

		require.Equal(t, 404, first(s.do(t, http.MethodGet, "/s/missing/config", "")))
		require.Equal(t, 404, first(s.do(t, http.MethodGet, "/s/missing/data/"+id("x"), "")))
		require.Equal(t, list, first(s.do(t, http.MethodGet, "/s/missing/data/", "")))
		require.Equal(t, list, first(s.do(t, http.MethodGet, "/s/missing/locks/", "")))

		require.NoDirExists(t, filepath.Join(s.root, "s", "missing"))
		require.Empty(t, s.store.writes)
	})
}

// TestWritesTo: two spellings of one repository share their claims, and two
// repositories do not.
func TestWritesTo(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		a := s.store.writesTo("a")

		require.Same(t, a, s.store.writesTo("a"))
		require.NotSame(t, a, s.store.writesTo("b"))
		require.NotSame(t, a, s.stores["n"]["side"].writesTo("a"))
		require.Equal(t, backend == "rclone", a == s.store.writesTo("A"))
	})
}
