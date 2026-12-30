package serve

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/prune"
)

// backup starts restic on a client. It ends as after a Ctrl-C if ctx does.
func (s *pruneSite) backup(ctx context.Context, t *testing.T, url, src string) <-chan error {
	t.Helper()

	return s.backupTo(ctx, t, url, src, io.Discard)
}

// backupTo also writes to out what restic says.
func (s *pruneSite) backupTo(ctx context.Context, t *testing.T, url, src string, out io.Writer) <-chan error {
	t.Helper()

	cmd := exec.CommandContext(ctx, s.bin, "-r", "rest:"+url+"/s/mine/", "--retry-lock=1m", "backup", src)
	cmd.Env = append(os.Environ(), "RESTIC_PASSWORD=geheim", "RESTIC_CACHE_DIR="+t.TempDir())
	cmd.Stdout = io.MultiWriter(t.Output(), out)
	cmd.Stderr = cmd.Stdout
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGINT) }

	require.NoError(t, cmd.Start())

	done := make(chan error, 1)

	go func() { done <- cmd.Wait() }()

	return done
}

// ask starts a prune of mine and returns what it says.
func (s *pruneSite) ask(t *testing.T) (*lockedBuffer, <-chan error) {
	t.Helper()

	out, done := &lockedBuffer{}, make(chan error, 1)

	go func() { done <- prune.Ask(t.Context(), s.url+"/s/mine", []byte("geheim"), out) }()

	return out, done
}

func ends(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(time.Minute):
		require.Fail(t, "it does not end")

		return nil
	}
}

// addFile puts a new file next to those of the backups before.
func addFile(t *testing.T, src string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(src, "new"), []byte(strings.Repeat(t.Name(), 10_000)), 0o600))
}

// awaitRefusal returns when a prune has refused an upload.
func (s *pruneSite) awaitRefusal(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "held")) > 0
	}, 20*time.Second, time.Millisecond)
}

// isWhole reads all of mine, too.
func (s *pruneSite) isWhole(t *testing.T, src string) {
	t.Helper()
	s.must(t, "mine", "check", "--read-data")
	s.restores(t, src)
}

// restores compares src with its newest backup.
func (s *pruneSite) restores(t *testing.T, src string) {
	t.Helper()

	restored := t.TempDir()
	s.must(t, "mine", "restore", "latest", "--target", restored)

	want, err := os.ReadDir(src)
	require.NoError(t, err)
	require.Greater(t, len(want), len(fiveAges))

	for _, f := range want {
		content, err := os.ReadFile(filepath.Join(src, f.Name()))
		require.NoError(t, err)

		got, err := os.ReadFile(filepath.Join(restored, src, f.Name()))
		require.NoError(t, err)
		require.True(t, bytes.Equal(content, got), f.Name())
	}
}

// TestBackupThenPrune: a prune waits for a backup that has all but its snapshot
// stored. It does so if the cloud does not list the lock, too.
func TestBackupThenPrune(t *testing.T) {
	for name, hidden := range map[string]bool{"lock is listed": false, "lock is hidden": true} {
		t.Run(name, func(t *testing.T) {
			s := newPruneSite(t, "rclone")
			src := s.fill(t, "mine", fiveAges...)
			SetPollForTesting(t, 10*time.Millisecond, time.Minute)

			if hidden {
				s.hide(func(typ, _ string) bool { return typ == typLocks })
			}

			target, err := url.Parse(s.url)
			require.NoError(t, err)

			reached, proceed := make(chan struct{}), make(chan struct{})
			once := sync.OnceFunc(func() { close(reached) })
			proxy := httputil.NewSingleHostReverseProxy(target)
			gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/snapshots/") {
					once()
					await(t, proceed)
				}

				proxy.ServeHTTP(w, r)
			}))
			t.Cleanup(gate.Close)

			addFile(t, src)

			backup := s.backup(t.Context(), t, gate.URL, src)
			<-reached

			out, pruned := s.ask(t)

			require.Eventually(t, func() bool {
				return strings.Contains(out.String(), "waiting for clients: 1 locks") || len(pruned) > 0
			}, 20*time.Second, time.Millisecond)
			require.NotContains(t, out.String(), "waiting for other prunes")
			require.False(t, s.isClosed())

			close(proceed)
			require.NoError(t, ends(t, backup))
			require.NoError(t, ends(t, pruned))
			require.Len(t, s.snapshots(t), 3)
			s.isWhole(t, src)
		})
	}
}

// TestBackupMeetsHold: a backup begins during a prune, before that has a lock or
// while it works. It waits, also if the cloud does not list any lock, and then
// does not build on what the prune deleted.
func TestBackupMeetsHold(t *testing.T) {
	start := newPruneSite(t, "disk")
	// The first backup has what comes back, and the prune deletes that one.
	src := bringBack(t, start, start.fill(t, "mine", fiveAges...))

	for _, tt := range []struct {
		step, path string
		hidden     bool
	}{
		{"", "/snapshots/", false},
		{"prune", "/index/", false},
		{"prune", "/index/", true},
	} {
		t.Run(fmt.Sprintf("%s, lock is hidden %t", cmp.Or(tt.step, "no lock"), tt.hidden), func(t *testing.T) {
			if testing.Short() && tt.step == "prune" && !tt.hidden {
				t.Skip("the hidden one is harder")
			}

			s := start.copy(t, "rclone")

			if tt.hidden {
				s.hide(func(typ, _ string) bool { return typ == typLocks })
			}

			reached, proceed := make(chan struct{}), make(chan struct{})
			once := sync.OnceFunc(func() { close(reached) })

			s.watch(func(r *http.Request) {
				if r.URL.Path == tt.path && s.step() == tt.step {
					once()
					await(t, proceed)
				}
			})

			_, pruned := s.ask(t)
			<-reached

			out := &lockedBuffer{}
			backup := s.backupTo(t.Context(), t, s.url, src, out)

			require.Eventually(t, func() bool {
				return strings.Contains(out.String(), "already locked") ||
					testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "held")) > 0
			}, 20*time.Second, time.Millisecond)
			close(proceed)

			require.NoError(t, ends(t, pruned))
			require.NoError(t, ends(t, backup))
			require.Len(t, s.snapshots(t), 3)
			s.isWhole(t, src)
		})
	}
}

// TestLateSnapshot: a client is away for so long that a prune takes its lock for
// dead, and removes the packs that no snapshot has yet. Then it goes on.
func TestLateSnapshot(t *testing.T) {
	s := newPruneSite(t, "disk")
	src := s.fill(t, "mine", 0)
	addFile(t, src)

	server, err := url.Parse(s.url)
	require.NoError(t, err)

	reached, proceed := make(chan struct{}), make(chan struct{})
	arrives := sync.OnceFunc(func() { close(reached) })
	proxy := httputil.NewSingleHostReverseProxy(server)
	network := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/snapshots/") {
			arrives()
			await(t, proceed)
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(network.Close)

	var out lockedBuffer

	backup := s.backupTo(t.Context(), t, network.URL, src, &out)
	await(t, reached)

	w := s.store.writesTo("mine")
	for lock := range w.clientLocks() {
		w.addLock(lock, time.Now().Add(-36*time.Minute), false)
	}

	packs := len(s.packs(t))
	_, err = s.prune(t)
	require.NoError(t, err)
	require.Less(t, len(s.packs(t)), packs)

	close(proceed)
	require.Error(t, ends(t, backup))
	require.Contains(t, out.String(), "403")
	require.Len(t, s.snapshots(t), 1)

	require.NoError(t, ends(t, s.backup(t.Context(), t, s.url, src)))
	s.must(t, "mine", "check", "--read-data")
}

// bringBack returns a directory with src and what only its first backup in s has.
func bringBack(t *testing.T, s *pruneSite, src string) string {
	t.Helper()

	restored := t.TempDir()
	s.must(t, "mine", "restore", s.snapshots(t)[0], "--target", restored)

	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(src)))
	require.NoError(t, os.Rename(filepath.Join(restored, src, "changes"), filepath.Join(dir, "back")))

	return dir
}

// TestBackupRetries: a backup that begins as the last restic is done meets the
// hold, and goes through once that ends.
func TestBackupRetries(t *testing.T) {
	s := newPruneSite(t, "rclone")
	src := s.fill(t, "mine", fiveAges...)

	var last atomic.Bool

	unlocked, proceed := make(chan struct{}), make(chan struct{})

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		err := next.Serve(w, r)

		if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/locks/") && s.step() == "prune" && last.CompareAndSwap(false, true) {
			close(unlocked)
			await(t, proceed)
		}

		return err
	})

	_, pruned := s.ask(t)
	<-unlocked
	addFile(t, src)

	backup := s.backup(t.Context(), t, s.url, src)
	s.awaitRefusal(t)
	close(proceed)
	require.NoError(t, ends(t, pruned))
	require.NoError(t, ends(t, backup))
	require.Len(t, s.snapshots(t), 3)
	s.isWhole(t, src)
}
