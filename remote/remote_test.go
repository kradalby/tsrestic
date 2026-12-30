package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	_ "github.com/rclone/rclone/backend/alias"
	_ "github.com/rclone/rclone/backend/local"
	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/stretchr/testify/require"
)

// started is before all that a test stores.
var started = time.Now()

// openers log in for the sections of type "test".
var openers sync.Map

func TestMain(m *testing.M) {
	fs.Register(&fs.RegInfo{
		Name: "test",
		NewFs: func(ctx context.Context, name, _ string, _ configmap.Mapper) (fs.Fs, error) {
			open, _ := openers.Load(name)

			return open.(func(context.Context) (fs.Fs, error))(ctx)
		},
	})

	os.Exit(run(m))
}

func run(m *testing.M) int {
	dir, err := os.MkdirTemp("", "remote")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	conf := filepath.Join(dir, "rclone.conf")
	if err := os.WriteFile(conf, []byte("[saved]\ntype = memory\n"), 0o600); err != nil {
		panic(err)
	}

	if err := Setup(conf, nil, slog.New(slog.DiscardHandler)); err != nil {
		panic(err)
	}

	return m.Run()
}

var sections atomic.Int64

// section adds one to the configuration and returns its name.
func section(options ...string) string {
	name := fmt.Sprintf("s-%d", sections.Add(1))
	for i := 0; i < len(options); i += 2 {
		config.FileSetValue(name, options[i], options[i+1])
	}

	return name
}

// repo opens a repository in the folder "store/repo" of a remote.
func repo(t *testing.T, section string) *Repo {
	t.Helper()

	s, err := Open(section + ":store")
	require.NoError(t, err)

	return s.Repo("repo", true)
}

func eachRemote(t *testing.T, f func(t *testing.T, r *Repo)) {
	t.Helper()

	t.Run("local", func(t *testing.T) { f(t, repo(t, section("type", "alias", "remote", t.TempDir()))) })
	t.Run("memory", func(t *testing.T) {
		s, err := Open(section("type", "memory") + ":")
		require.NoError(t, err)
		// All of them share one memory.
		f(t, s.Repo(fmt.Sprintf("bucket-%d/repo", sections.Add(1)), true))
	})
}

// faulty is a remote on a local directory of which a test replaces parts.
type faulty struct {
	fs.Fs

	put  func(in io.Reader, src fs.ObjectInfo) (fs.Object, error)
	look error
	list error
	open error
	hash error
	// remove is called ahead of a delete, and its error is the answer.
	remove func() error
	listR  fs.ListRFn
}

func (f *faulty) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if f.put != nil {
		return f.put(in, src)
	}

	return f.Fs.Put(ctx, in, src, options...)
}

func (f *faulty) NewObject(ctx context.Context, name string) (fs.Object, error) {
	if f.look != nil {
		return nil, f.look
	}

	o, err := f.Fs.NewObject(ctx, name)
	if err != nil {
		return o, err
	}

	if f.open != nil {
		o = closed{o, f.open}
	}

	if f.hash != nil {
		o = noHash{o, f.hash}
	}

	if f.remove != nil {
		o = removed{o, f.remove}
	}

	return o, nil
}

// removed is an object with a delete that fails.
type removed struct {
	fs.Object

	remove func() error
}

func (r removed) Remove(context.Context) error { return r.remove() }

func (f *faulty) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if f.list != nil {
		return nil, f.list
	}

	return f.Fs.List(ctx, dir)
}

func (f *faulty) Features() *fs.Features {
	features := *f.Fs.Features()
	features.ListR = f.listR

	return &features
}

// closed is an object that is there but does not open.
type closed struct {
	fs.Object

	err error
}

func (c closed) Open(context.Context, ...fs.OpenOption) (io.ReadCloser, error) { return nil, c.err }

type noHash struct {
	fs.Object

	err error
}

func (o noHash) Hash(context.Context, hash.Type) (string, error) { return "", o.err }

func newFaulty(t *testing.T) (*faulty, *Repo) {
	t.Helper()

	inner, err := fs.NewFs(t.Context(), t.TempDir())
	require.NoError(t, err)

	f, name := &faulty{Fs: inner}, section("type", "test")
	openers.Store(name, func(context.Context) (fs.Fs, error) { return f, nil })

	return f, repo(t, name)
}

func id(content string) string {
	sum := sha256.Sum256([]byte(content))

	return hex.EncodeToString(sum[:])
}

func do(ctx context.Context, r *Repo, method, path string, body io.Reader, size int, headers ...string) (*httptest.ResponseRecorder, error) {
	req := httptest.NewRequestWithContext(ctx, method, path, body)
	req.ContentLength = int64(size)

	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}

	w := httptest.NewRecorder()
	err := r.Serve(w, req)

	return w, err
}

func status(t *testing.T, r *Repo, method, path, body string) int {
	t.Helper()

	w, err := do(t.Context(), r, method, path, strings.NewReader(body), len(body))
	require.NoError(t, err)

	return w.Code
}

// names lists a type. rclone calls back from a goroutine of its own, and with a
// lock that it only gives back on a return: a require in there hangs for good.
func names(t *testing.T, r *Repo, typ string) map[string]int64 {
	t.Helper()

	got := map[string]int64{}

	require.NoError(t, r.Each(t.Context(), typ, func(name string, size int64, at time.Time) error {
		if _, twice := got[name]; twice {
			return fmt.Errorf("%s: twice", name)
		}

		// Some file systems only keep whole seconds.
		if now := time.Now(); at.Before(started.Truncate(time.Second)) || at.After(now) {
			return fmt.Errorf("%s: stored at %s, not from %s to %s", name, at, started, now)
		}

		got[name] = size

		return nil
	}))

	return got
}

func TestObject(t *testing.T) {
	eachRemote(t, func(t *testing.T, r *Repo) {
		const content = "0123456789"

		object := "/data/" + id(content)
		require.Equal(t, 200, status(t, r, "POST", object, content))

		for _, tt := range []struct {
			asked, body, answered string
			code                  int
		}{
			{"", content, "", 200},
			{"bytes=2-4", "234", "bytes 2-4/10", 206},
			{"bytes=7-", "789", "bytes 7-9/10", 206},
			{"bytes=7-9223372036854775807", "789", "bytes 7-9/10", 206},
			{"bytes=-3", "789", "bytes 7-9/10", 206},
			{"bytes=-30", content, "bytes 0-9/10", 206},
			{"bytes=10-", "", "bytes */10", 416},
			{"bytes=4-2", "", "bytes */10", 416},
			{"bytes=-0", "", "bytes */10", 416},
			{"bytes=-", "", "bytes */10", 416},
			{"bytes=0-1,3-4", "", "bytes */10", 416},
			{"nonsense", "", "bytes */10", 416},
		} {
			for _, method := range []string{"GET", "HEAD"} {
				var headers []string
				if tt.asked != "" {
					headers = []string{"Range", tt.asked}
				}

				w, err := do(t.Context(), r, method, object, nil, 0, headers...)
				require.NoError(t, err)
				require.Equal(t, tt.code, w.Code, tt.asked)
				require.Equal(t, tt.answered, w.Header().Get("Content-Range"), tt.asked)

				if tt.code != 416 {
					require.Equal(t, strconv.Itoa(len(tt.body)), w.Header().Get("Content-Length"), tt.asked)
				}

				if method == "GET" {
					require.Equal(t, tt.body, w.Body.String(), tt.asked)
				} else {
					require.Empty(t, w.Body.String())
				}
			}
		}

		for _, path := range []string{"/config", "/data/" + id("none"), "/locks/" + id("none")} {
			require.Equal(t, 404, status(t, r, "GET", path, ""), path)
			require.Equal(t, 404, status(t, r, "HEAD", path, ""), path)
		}
	})
}

// TestUpload: what is not whole and right never shows.
func TestUpload(t *testing.T) {
	eachRemote(t, func(t *testing.T, r *Repo) {
		spool := t.TempDir()
		t.Setenv("TMPDIR", spool)

		// Reaches the disk before the end is known to be bad.
		content := strings.Repeat("content", 100000)
		object := "/data/" + id(content)
		gone := errors.New("client is gone")

		for name, tt := range map[string]struct {
			body io.Reader
			err  error
		}{
			"short":       {body: strings.NewReader(content[1:])},
			"long":        {body: strings.NewReader(content + "x")},
			"wrong":       {body: strings.NewReader(strings.ToUpper(content))},
			"client gone": {io.MultiReader(strings.NewReader(content[1:]), iotest.ErrReader(gone)), gone},
		} {
			w, err := do(t.Context(), r, "POST", object, tt.body, len(content))
			require.ErrorIs(t, err, tt.err, name)

			if tt.err == nil {
				require.Equal(t, 400, w.Code, name)
			}

			require.Empty(t, names(t, r, "data"), name)
		}

		require.Equal(t, 200, status(t, r, "POST", object, content))
		require.Equal(t, map[string]int64{id(content): int64(len(content))}, names(t, r, "data"))
		require.Equal(t, 200, status(t, r, "POST", "/config", "any content"))

		left, err := os.ReadDir(spool)
		require.NoError(t, err)
		require.Empty(t, left)
	})
}

func TestNoOverwrite(t *testing.T) {
	eachRemote(t, func(t *testing.T, r *Repo) {
		full := *r
		full.appendOnly = false

		for path, content := range map[string]string{
			"/config": "config", "/data/" + id("a"): "a", "/locks/" + id("a"): "a",
		} {
			require.Equal(t, 200, status(t, r, "POST", path, content))

			for _, r := range []*Repo{r, &full} {
				require.Equal(t, 403, status(t, r, "POST", path, content))
				require.Equal(t, 403, status(t, r, "POST", path, "other"))
			}

			w, err := do(t.Context(), r, "GET", path, nil, 0)
			require.NoError(t, err)
			require.Equal(t, content, w.Body.String())
		}
	})
}

func TestDelete(t *testing.T) {
	eachRemote(t, func(t *testing.T, r *Repo) {
		full := *r
		full.appendOnly = false

		for _, typ := range []string{"config", "data", "index", "keys", "locks", "snapshots"} {
			path := "/" + typ + "/" + id("a")
			if typ == "config" {
				path = "/config"
			}

			require.Equal(t, 200, status(t, r, "POST", path, "a"))

			if typ != "locks" {
				require.Equal(t, 403, status(t, r, "DELETE", path, ""), path)
				require.Equal(t, 200, status(t, r, "HEAD", path, ""), path)
				require.Equal(t, 200, status(t, &full, "DELETE", path, ""), path)
			}

			if typ == "locks" {
				require.Equal(t, 200, status(t, &full, "DELETE", path, ""), path)
			}

			require.Equal(t, 404, status(t, &full, "DELETE", path, ""), path)
			require.Equal(t, 404, status(t, r, "HEAD", path, ""), path)
		}

		require.Equal(t, 200, status(t, r, "POST", "/locks/"+id("b"), "b"))
		require.Equal(t, 200, status(t, r, "DELETE", "/locks/"+id("b"), ""))
		require.Empty(t, names(t, r, "locks"))
	})

	// It goes between the look for it and the delete. A prune has to hear of that.
	f, r := newFaulty(t)
	require.Equal(t, 200, status(t, r, "POST", "/locks/"+id("a"), "a"))

	f.remove = func() error { return fs.ErrorObjectNotFound }

	require.Equal(t, 404, status(t, r, "DELETE", "/locks/"+id("a"), ""))
}

func TestEach(t *testing.T) {
	eachRemote(t, func(t *testing.T, r *Repo) {
		require.Empty(t, names(t, r, "data"), "no folder")

		want := map[string]int64{}

		for i := range 3000 {
			content := strconv.Itoa(i)
			want[id(content)] = int64(len(content))

			require.Equal(t, 200, status(t, r, "POST", "/data/"+id(content), content))
		}

		require.Equal(t, 200, status(t, r, "POST", "/index/"+id("an index"), "an index"))
		require.Equal(t, want, names(t, r, "data"))
		require.Equal(t, map[string]int64{id("an index"): 8}, names(t, r, "index"))

		require.Equal(t, 200, status(t, r, "POST", "/locks/"+id("a"), "a"))
		require.Equal(t, 200, status(t, r, "DELETE", "/locks/"+id("a"), ""))
		require.Empty(t, names(t, r, "locks"), "an empty folder")

		full := errors.New("no more")
		require.ErrorIs(t, r.Each(t.Context(), "data", func(string, int64, time.Time) error { return full }), full)
	})
}

// TestPutFails: a broken object is no success. It stays, because the name may have
// the good one of another try by now.
func TestPutFails(t *testing.T) {
	for name, failure := range map[string]error{"error": errors.New("connection lost"), "no error": nil} {
		t.Run(name, func(t *testing.T) {
			f, r := newFaulty(t)
			f.remove = func() error {
				t.Error("a delete")

				return nil
			}
			f.put = func(in io.Reader, src fs.ObjectInfo) (fs.Object, error) {
				o, err := f.Fs.Put(t.Context(), io.LimitReader(in, src.Size()/2), src)
				require.NoError(t, err)

				return o, failure
			}

			_, err := do(t.Context(), r, "POST", "/data/"+id("content"), strings.NewReader("content"), 7)
			require.Error(t, err)

			if failure != nil {
				require.ErrorIs(t, err, failure)
			}

			require.Equal(t, map[string]int64{id("content"): 3}, names(t, r, "data"))
		})
	}
}

// TestPutAnswerLost: the object is stored, and only its answer went missing,
// with the time of the request.
func TestPutAnswerLost(t *testing.T) {
	f, r := newFaulty(t)
	ctx, cancel := context.WithCancel(t.Context())
	f.put = func(in io.Reader, src fs.ObjectInfo) (fs.Object, error) {
		_, err := f.Fs.Put(context.WithoutCancel(ctx), in, src)
		require.NoError(t, err)
		cancel()

		return nil, ctx.Err()
	}

	w, err := do(ctx, r, "POST", "/data/"+id("content"), strings.NewReader("content"), 7)
	require.NoError(t, err)
	require.Equal(t, 200, w.Code)
	require.Equal(t, map[string]int64{id("content"): 7}, names(t, r, "data"))
}

// TestPutLost: nothing arrived.
func TestPutLost(t *testing.T) {
	f, r := newFaulty(t)
	failure := errors.New("connection lost")
	f.put = func(io.Reader, fs.ObjectInfo) (fs.Object, error) { return nil, failure }

	_, err := do(t.Context(), r, "POST", "/data/"+id("content"), strings.NewReader("content"), 7)
	require.ErrorIs(t, err, failure)
}

// A stale lookup says there is no config. The failed Put never touched it.
func TestPutKeepsConfig(t *testing.T) {
	f, r := newFaulty(t)
	require.Equal(t, 200, status(t, r, "POST", "/config", "original"))

	f.look = fs.ErrorObjectNotFound
	f.put = func(io.Reader, fs.ObjectInfo) (fs.Object, error) {
		f.look = nil

		return nil, io.ErrUnexpectedEOF
	}

	_, err := do(t.Context(), r, "POST", "/config", strings.NewReader("other"), 5)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	got, err := do(t.Context(), r, "GET", "/config", nil, 0)
	require.NoError(t, err)
	require.Equal(t, "original", got.Body.String())
}

func TestPutChecksContent(t *testing.T) {
	for _, readErr := range []error{nil, io.ErrUnexpectedEOF} {
		t.Run(fmt.Sprint(readErr), func(t *testing.T) {
			f, r := newFaulty(t)
			f.open = readErr
			f.hash = hash.ErrUnsupported
			f.put = func(in io.Reader, src fs.ObjectInfo) (fs.Object, error) {
				_, err := f.Fs.Put(t.Context(), in, src)
				require.NoError(t, err)

				return nil, io.ErrClosedPipe
			}

			_, err := do(t.Context(), r, "POST", "/index/"+id("index"), strings.NewReader("index"), 5)
			require.ErrorIs(t, err, readErr)
			require.Equal(t, map[string]int64{id("index"): 5}, names(t, r, "index"))
		})
	}
}

// TestEachRestarts has a list that breaks off and starts again.
func TestEachRestarts(t *testing.T) {
	f, r := newFaulty(t)

	for _, content := range []string{"a", "b", "c"} {
		require.Equal(t, 200, status(t, r, "POST", "/index/"+id(content), content))
	}

	var broken error

	f.listR = func(ctx context.Context, dir string, callback fs.ListRCallback) error {
		entries, err := f.List(ctx, dir)
		require.NoError(t, err)
		require.NoError(t, callback(entries[:2]))

		if broken != nil {
			return broken
		}

		return callback(entries)
	}

	require.Len(t, names(t, r, "index"), 3)

	// A part must not pass for an empty folder.
	broken = fs.ErrorDirNotFound
	require.ErrorIs(t, r.Each(t.Context(), "index", func(string, int64, time.Time) error { return nil }), broken)
}

// TestEachCompares: Jotta has two ways to list, and one of them may be wrong.
func TestEachCompares(t *testing.T) {
	for _, typ := range []string{"snapshots", "index", "data"} {
		f, client := newFaulty(t)
		local := *client
		local.appendOnly = false

		for _, content := range []string{"a", "b"} {
			require.Equal(t, 200, status(t, client, "POST", "/"+typ+"/"+id(content), content))
		}

		require.Len(t, names(t, &local, typ), 2)

		for name, listR := range map[string]fs.ListRFn{
			"less":      func(context.Context, string, fs.ListRCallback) error { return nil },
			"no folder": func(context.Context, string, fs.ListRCallback) error { return fs.ErrorDirNotFound },
		} {
			f.listR = listR

			require.Empty(t, names(t, client, typ), name)

			err := local.Each(t.Context(), typ, func(string, int64, time.Time) error { return nil })
			if typ == "data" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "lacks 0 of them and has 2 others", name)
			}
		}

		if typ == "data" {
			continue
		}

		// The other one is wrong.
		entries, err := f.Fs.List(t.Context(), "store/repo/"+typ)
		require.NoError(t, err)

		f.listR = func(_ context.Context, _ string, callback fs.ListRCallback) error { return callback(entries) }

		for _, f.list = range []error{fs.ErrorDirNotFound, io.ErrUnexpectedEOF} {
			require.Error(t, local.Each(t.Context(), typ, func(string, int64, time.Time) error { return nil }))
		}
	}
}

// TestOpenError: restic gives up on a 404.
func TestOpenError(t *testing.T) {
	f, r := newFaulty(t)
	require.Equal(t, 200, status(t, r, "POST", "/data/"+id("a"), "a"))

	for _, f.open = range []error{errors.New("no answer"), fs.ErrorObjectNotFound} {
		w, err := do(t.Context(), r, "GET", "/data/"+id("a"), nil, 0)
		require.ErrorIs(t, err, f.open)
		require.Empty(t, w.Header())
	}
}

// TestLookError: not knowing is not the same as missing.
func TestLookError(t *testing.T) {
	f, r := newFaulty(t)
	f.look = errors.New("no answer")

	for _, method := range []string{"HEAD", "GET", "POST", "DELETE"} {
		w, err := do(t.Context(), r, method, "/locks/"+id("a"), strings.NewReader("a"), 1)
		require.ErrorIs(t, err, f.look, method)
		require.Empty(t, w.Header(), method)
	}

	f.look = nil

	require.Empty(t, names(t, r, "locks"))
}

// TestOpenOutlivesRequest: rclone renews the token with the context that the
// Fs was opened with.
func TestOpenOutlivesRequest(t *testing.T) {
	f, _ := newFaulty(t)
	name := section("type", "test")

	var login context.Context //nolint:containedctx // as rclone does

	openers.Store(name, func(ctx context.Context) (fs.Fs, error) {
		login = ctx //nolint:fatcontext // to look at it

		return f, nil
	})

	r := repo(t, name)
	ctx, cancel := context.WithCancel(t.Context())
	_, err := do(ctx, r, "HEAD", "/config", nil, 0)
	require.NoError(t, err)
	cancel()

	require.NoError(t, login.Err())
	require.Equal(t, 404, status(t, r, "HEAD", "/config", ""))
}

// TestLoginStalls: it ends in time, and nobody has to wait that long.
func TestLoginStalls(t *testing.T) {
	before := loginTime
	loginTime = 500 * time.Millisecond

	t.Cleanup(func() { loginTime = before })

	f, _ := newFaulty(t)
	name := section("type", "test")

	var (
		tries atomic.Int64
		good  context.Context //nolint:containedctx // rclone renews the token with it
	)

	openers.Store(name, func(ctx context.Context) (fs.Fs, error) {
		if tries.Add(1) == 1 {
			<-ctx.Done()

			return nil, ctx.Err()
		}

		good = ctx //nolint:fatcontext // to look at it

		return f, nil
	})

	r := repo(t, name)
	left := make(chan error, 2)

	for range cap(left) {
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()

			left <- r.Each(ctx, "data", nil)
		}()
	}

	for range cap(left) {
		select {
		case err := <-left:
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorIs(t, err, ErrUnavailable)
		case <-time.After(20 * time.Second):
			require.Fail(t, "a request waits for a login that stalls")
		}
	}

	_, err := do(t.Context(), r, "HEAD", "/config", nil, 0)
	require.ErrorIs(t, err, ErrUnavailable)
	require.EqualValues(t, 1, tries.Load())
	require.Equal(t, 404, status(t, r, "HEAD", "/config", ""))

	// The end of the time must not end the login that went well.
	<-time.After(2 * loginTime)
	require.NoError(t, good.Err())
	require.Equal(t, 404, status(t, r, "HEAD", "/config", ""))
	require.EqualValues(t, 2, tries.Load())
}

func TestOneLogin(t *testing.T) {
	f, _ := newFaulty(t)
	name := section("type", "test")

	var tries atomic.Int64

	openers.Store(name, func(context.Context) (fs.Fs, error) {
		if tries.Add(1) == 1 {
			return nil, errors.New("no network")
		}

		return f, nil
	})

	a, err := Open(name + ":")
	require.NoError(t, err)
	b, err := Open(name + ":folder")
	require.NoError(t, err)
	require.Zero(t, tries.Load(), "at start")

	_, err = do(t.Context(), a.Repo("r", true), "HEAD", "/config", nil, 0)
	require.ErrorIs(t, err, ErrUnavailable)

	// Whoever is gone does not try.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, a.Repo("r", true).Each(ctx, "data", nil), ErrUnavailable)
	require.EqualValues(t, 1, tries.Load())

	var wg sync.WaitGroup

	for i := range 20 {
		wg.Go(func() {
			s := a
			if i%2 == 0 {
				s = b
			}

			w, err := do(t.Context(), s.Repo("r", true), "HEAD", "/config", nil, 0)
			if err != nil || w.Code != 404 {
				t.Errorf("%d %v", w.Code, err)
			}
		})
	}

	wg.Wait()
	require.EqualValues(t, 2, tries.Load())
}

func TestOpen(t *testing.T) {
	plain := section("type", "memory")

	for _, remote := range []string{"", ":", "unknown:", ":memory:", plain + ",hard_delete=true:", section("type", "unknown") + ":"} {
		_, err := Open(remote)
		require.Error(t, err, remote)
	}

	_, err := Open(section("type", "jottacloud") + ":")
	require.NoError(t, err)

	for _, key := range []string{"hard_delete", "no_versions", "trashed_only"} {
		t.Run(key, func(t *testing.T) {
			for value, ok := range map[string]bool{"false": true, "true": false, "1": false, "nonsense": false} {
				_, err := Open(section("type", "jottacloud", key, value) + ":")
				require.Equal(t, ok, err == nil, value)
			}

			// The section's environment wins over the backend's, then the file.
			name := section("type", "jottacloud", key, "false")
			t.Setenv(fs.OptionToEnv("jottacloud-"+key), "true")
			_, err := Open(name + ":")
			require.ErrorContains(t, err, key)
			t.Setenv(fs.ConfigToEnv(name, key), "false")
			_, err = Open(name + ":")
			require.NoError(t, err)
		})
	}
}

func TestSetup(t *testing.T) {
	log := slog.New(slog.DiscardHandler)

	good := config.GetConfigPath()

	t.Cleanup(func() { require.NoError(t, Setup(good, nil, log)) })

	dir := t.TempDir()
	conf := filepath.Join(dir, "rclone.conf")

	require.ErrorIs(t, Setup(conf, nil, log), os.ErrNotExist)
	require.Error(t, Setup(dir, nil, log), "a directory")

	require.NoError(t, os.WriteFile(conf, []byte("[remote]\ntype = memory\n"), 0o600))
	link := filepath.Join(t.TempDir(), "rclone.conf")
	require.NoError(t, os.Symlink(conf, link))

	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { os.Chmod(dir, 0o700) })

	// The link does not help: rclone writes where it points.
	for _, path := range []string{conf, link} {
		require.ErrorIs(t, Setup(path, nil, log), os.ErrPermission)
	}

	// rclone would ask for the password.
	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, os.WriteFile(conf, []byte("RCLONE_ENCRYPT_V0:\n"+strings.Repeat("AAAA", 20)+"\n"), 0o600))
	require.ErrorContains(t, Setup(conf, nil, log), "not allowed to ask")
}

// TestLoginIsSaved: the next start needs the token that rclone got last.
func TestLoginIsSaved(t *testing.T) {
	require.NoError(t, config.SetValueAndSave("saved", "token", "renewed"))

	got, err := os.ReadFile(config.GetConfigPath())
	require.NoError(t, err)
	require.Contains(t, string(got), "renewed")
}

// TestLinkedQuietly: rclone in the program changes nothing for the rest of it.
func TestLinkedQuietly(t *testing.T) {
	home := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDefaultLogger$", "-test.v")
	cmd.Env = []string{"HOME=" + home, "TMPDIR=" + t.TempDir()}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	require.Contains(t, string(out), "PASS: TestDefaultLogger")

	left, err := os.ReadDir(home)
	require.NoError(t, err)
	require.Empty(t, left)
}

func TestDefaultLogger(t *testing.T) {
	require.Equal(t, "*slog.defaultHandler", fmt.Sprintf("%T", slog.Default().Handler()))

	var out bytes.Buffer

	fs.SetLogger(slog.NewTextHandler(&out, nil))
	t.Cleanup(func() { fs.SetLogger(slog.DiscardHandler) })
	fs.Errorf(nil, "a failure")
	require.Contains(t, out.String(), "a failure")
}

func TestRepos(t *testing.T) {
	dir := t.TempDir()
	name := section("type", "alias", "remote", dir)

	for _, path := range []string{"a/data", "b", "store/c/data"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, path), 0o700))
	}

	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), nil, 0o600))

	for remote, want := range map[string][]string{name + ":": {"a", "b", "store"}, name + ":store": {"c"}, name + ":new": nil} {
		s, err := Open(remote)
		require.NoError(t, err)

		got, err := s.Repos(t.Context())
		require.NoError(t, err)
		require.ElementsMatch(t, want, got, remote)
	}

	f, r := newFaulty(t)
	f.list = errors.New("no network")
	_, err := (&Store{login: r.login}).Repos(t.Context())
	require.ErrorIs(t, err, f.list)
}

// loginToken is what the web page of Jotta gives out.
func loginToken(password string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(
		`{"username":"u","realm":"r","well_known_link":"http://id.test/well-known","auth_token":"` + password + `"}`))
}

// fakeJotta stands in for every host that rclone talks to, and knows one login
// token at a time.
type fakeJotta struct {
	// valid is the login token that is not spent yet.
	valid atomic.Value
	// broken replaces the answer to a login token.
	broken atomic.Pointer[http.HandlerFunc]
	// tries counts the login tokens that arrived.
	tries atomic.Int64
	// lost are the logins that Jotta has ended.
	lost sync.Map
}

func (f *fakeJotta) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Host + r.URL.Path {
	case "id.test/well-known":
		io.WriteString(w, `{"token_endpoint":"http://id.test/token"}`)
	case "id.test/token":
		f.tries.Add(1)

		if broken := f.broken.Load(); broken != nil {
			(*broken)(w, r)

			return
		}

		password := r.PostFormValue("password")
		if r.PostFormValue("grant_type") != "password" || !f.valid.CompareAndSwap(password, "") {
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, `{"error":"invalid_grant"}`)

			return
		}

		fmt.Fprintf(w, `{"access_token":"access-%[1]s","refresh_token":"refresh-%[1]s","token_type":"Bearer","expires_in":3600}`, "by-"+strings.ToUpper(password))
	case "api.jottacloud.com/account/v1/customer":
		if _, lost := f.lost.Load(r.Header.Get("Authorization")); lost {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		io.WriteString(w, `{"username":"u"}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// newFakeJotta is the proxy of rclone, so that nothing reaches the real one.
func newFakeJotta(t *testing.T) *fakeJotta {
	t.Helper()

	f := &fakeJotta{}
	f.valid.Store("")

	secure := httptest.NewTLSServer(f)
	t.Cleanup(secure.Close)

	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			f.ServeHTTP(w, r)

			return
		}

		to, err := net.Dial("tcp", secure.Listener.Addr().String())
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)

			return
		}
		defer to.Close()

		from, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer from.Close()

		io.WriteString(from, "HTTP/1.1 200 OK\r\n\r\n")

		go io.Copy(to, from)

		io.Copy(from, to)
	}))
	t.Cleanup(proxy.Close)

	ci := fs.GetConfig(context.Background())
	before := *ci
	ci.HTTPProxy, ci.InsecureSkipVerify = proxy.URL, true

	t.Cleanup(func() { ci.HTTPProxy, ci.InsecureSkipVerify = before.HTTPProxy, before.InsecureSkipVerify })

	return f
}

// jottaStart is a start of the program on conf, with a login token if there is
// one. It returns how a request logs in.
func jottaStart(t *testing.T, conf, token string, log io.Writer) func(context.Context) error {
	t.Helper()

	files := map[string]string{}

	if token != "" {
		files["Jotta"] = filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(files["Jotta"], []byte(token+"\n"), 0o600))
	}

	loginsMu.Lock()
	delete(logins, "Jotta")
	loginsMu.Unlock()

	good := config.GetConfigPath()

	t.Cleanup(func() { require.NoError(t, Setup(good, nil, slog.New(slog.DiscardHandler))) })
	require.NoError(t, Setup(conf, files, slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug}))))

	s, err := Open("Jotta:")
	require.NoError(t, err)

	return func(ctx context.Context) error {
		_, err := s.login.open(ctx)

		return err
	}
}

func TestLoginToken(t *testing.T) {
	jotta := newFakeJotta(t)
	conf := filepath.Join(t.TempDir(), "rclone.conf")

	var log bytes.Buffer

	saved := func() string {
		t.Helper()

		got, err := os.ReadFile(conf)
		require.NoError(t, err)
		require.NotContains(t, string(got)+log.String(), "geheim")
		require.NotContains(t, string(got)+log.String(), loginToken("geheim-1"))

		return string(got)
	}

	jotta.valid.Store("geheim-1")

	open := jottaStart(t, conf, loginToken("geheim-1"), &log)
	require.Zero(t, jotta.tries.Load(), "at start")
	require.NoError(t, open(t.Context()))
	require.Contains(t, saved(), "refresh-by-GEHEIM-1")

	st, err := os.Stat(conf)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), st.Mode())

	// It is spent now, and nobody asks whether it still works.
	for _, token := range []string{loginToken("geheim-1"), ""} {
		require.NoError(t, jottaStart(t, conf, token, &log)(t.Context()))
		require.EqualValues(t, 1, jotta.tries.Load())
	}

	// Jotta ends the login. A new token is all it takes, and the repositories
	// stay where they are.
	jotta.lost.Store("Bearer access-by-GEHEIM-1", true)
	config.FileSetValue("Jotta", "mountpoint", "Other")
	config.SaveConfig()

	require.ErrorIs(t, jottaStart(t, conf, loginToken("geheim-1"), &log)(t.Context()), ErrUnavailable)

	jotta.valid.Store("geheim-2")
	require.NoError(t, jottaStart(t, conf, loginToken("geheim-2"), &log)(t.Context()))
	require.Contains(t, saved(), "refresh-by-GEHEIM-2")
	require.NotContains(t, saved(), "GEHEIM-1")
	require.Regexp(t, `mountpoint += Other`, saved())
	require.EqualValues(t, 2, jotta.tries.Load())

	// A spent one, as with a login by hand, does not cost the login.
	require.NoError(t, jottaStart(t, conf, loginToken("geheim-1"), &log)(t.Context()))
	require.Contains(t, saved(), "refresh-by-GEHEIM-2")
}

func TestLoginTokenRefused(t *testing.T) {
	jotta := newFakeJotta(t)
	conf := filepath.Join(t.TempDir(), "rclone.conf")

	var log bytes.Buffer

	// As after the loss of the state.
	open := jottaStart(t, conf, loginToken("geheim-1"), &log)

	for range 3 {
		err := open(t.Context())
		require.ErrorIs(t, err, ErrUnavailable)
		require.ErrorContains(t, err, "make a new one")
		require.NotContains(t, err.Error()+log.String(), "geheim")
	}

	// Jotta may lock an account that is wrong too often.
	require.EqualValues(t, 1, jotta.tries.Load())

	got, err := os.ReadFile(conf)
	require.NoError(t, err)
	require.Equal(t, "[Jotta]\ntype = jottacloud", strings.TrimSpace(string(got)))
}

// TestLoginTokenRetried: what does not spend the token does not give up on it,
// and leaves nothing that passes for a login.
func TestLoginTokenRetried(t *testing.T) {
	jotta := newFakeJotta(t)

	for name, broken := range map[string]http.HandlerFunc{
		"unavailable": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
		"cut off":     func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"no login":    func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, `{}`) },
		"no refresh": func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, `{"access_token":"a","expires_in":3600}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			conf := filepath.Join(t.TempDir(), "rclone.conf")
			open := jottaStart(t, conf, loginToken("geheim"), io.Discard)

			jotta.valid.Store("geheim")
			jotta.broken.Store(&broken)
			require.ErrorIs(t, open(t.Context()), ErrUnavailable)

			got, err := os.ReadFile(conf)
			require.NoError(t, err)
			require.NotContains(t, string(got), "token")

			jotta.broken.Store(nil)
			require.NoError(t, open(t.Context()))

			// The old login still works, but must not take the place of the new one.
			open = jottaStart(t, conf, loginToken("new"), io.Discard)

			jotta.valid.Store("new")
			jotta.broken.Store(&broken)
			require.ErrorIs(t, open(t.Context()), ErrUnavailable)

			jotta.broken.Store(nil)
			require.NoError(t, open(t.Context()))

			got, err = os.ReadFile(conf)
			require.NoError(t, err)
			require.Contains(t, string(got), "refresh-by-NEW")
		})
	}
}

// TestLoginTokenAnswerLost: the token is spent and brought nothing, so the old login
// has to do.
func TestLoginTokenAnswerLost(t *testing.T) {
	jotta := newFakeJotta(t)
	conf := filepath.Join(t.TempDir(), "rclone.conf")

	jotta.valid.Store("old")
	require.NoError(t, jottaStart(t, conf, loginToken("old"), io.Discard)(t.Context()))

	lost := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		jotta.valid.Store("")
		jotta.broken.Store(nil)
		panic(http.ErrAbortHandler)
	})

	open := jottaStart(t, conf, loginToken("new"), io.Discard)

	jotta.valid.Store("new")
	jotta.broken.Store(&lost)
	require.ErrorIs(t, open(t.Context()), ErrUnavailable)
	require.NoError(t, open(t.Context()))

	got, err := os.ReadFile(conf)
	require.NoError(t, err)
	require.Contains(t, string(got), "refresh-by-OLD")
}

// TestLoginTokenOutlivesRequest: the answer to a spent token comes only once.
func TestLoginTokenOutlivesRequest(t *testing.T) {
	jotta := newFakeJotta(t)
	conf := filepath.Join(t.TempDir(), "rclone.conf")
	open := jottaStart(t, conf, loginToken("geheim"), io.Discard)
	ctx, cancel := context.WithCancel(t.Context())

	hangUp := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		jotta.broken.Store(nil)
		jotta.ServeHTTP(w, r)
	})

	jotta.valid.Store("geheim")
	jotta.broken.Store(&hangUp)
	open(ctx)
	require.NoError(t, open(t.Context()), "a second exchange would be refused")

	got, err := os.ReadFile(conf)
	require.NoError(t, err)
	require.Contains(t, string(got), "refresh-by-GEHEIM")
}

// TestLoginTokenNotSpent: a login that cannot be saved is not worth a token.
func TestLoginTokenNotSpent(t *testing.T) {
	jotta := newFakeJotta(t)
	dir := t.TempDir()
	open := jottaStart(t, filepath.Join(dir, "rclone.conf"), loginToken("geheim"), io.Discard)

	jotta.valid.Store("geheim")
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	require.ErrorIs(t, open(t.Context()), os.ErrPermission)
	require.Zero(t, jotta.tries.Load())

	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, open(t.Context()))
}

func TestLoginTokenSetup(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	good := config.GetConfigPath()

	t.Cleanup(func() { require.NoError(t, Setup(good, nil, log)) })

	dir := t.TempDir()
	conf, token := filepath.Join(dir, "rclone.conf"), filepath.Join(dir, "token")

	require.NoError(t, os.WriteFile(conf, []byte("[remote]\ntype = memory\n"), 0o600))
	require.ErrorIs(t, Setup(conf, map[string]string{"remote": token}, log), os.ErrNotExist)
	require.NoError(t, os.WriteFile(token, []byte("x"), 0o600))
	require.ErrorContains(t, Setup(conf, map[string]string{"remote": token}, log), "memory")
}
