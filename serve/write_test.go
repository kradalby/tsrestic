package serve

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
)

func post(typ, id, headers, body string) string {
	return "POST /s/mine/" + typ + "/" + id + " HTTP/1.1\r\nHost: x\r\n" + headers + "\r\n" + body
}

func length(n int) string { return fmt.Sprintf("Content-Length: %d\r\n", n) }

// methods has every method that some server gives a meaning, and some that none does.
var methods = []string{
	"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT", "MKCOL", "MOVE", "COPY", "PROPFIND", "post", "delete", "X",
}

// TestNothingIsLost is the guarantee. A client with a grant sends everything
// it can think of, and what was stored before is still there, unchanged and
// with its time.
func TestNothingIsLost(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.NoError(t, os.WriteFile(filepath.Join(s.root, "outside"), []byte("outside"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(s.root, "s", "mine", "keys", id("key")), []byte("key"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(s.root, "s", "other", "keys", id("key")), []byte("key"), 0o600))

		types := []string{"data", "index", "snapshots", "keys"}
		for _, typ := range types[:3] {
			require.Equal(t, 200, s.add(t, typ, "stored "+typ))
		}

		before := s.tree(t)

		var paths []string

		for _, repo := range []string{"s/mine", "s/other", "s/missing", "s/side", "s/..", "side/mine", "s", ".."} {
			for _, typ := range append(types, "locks") {
				content := "stored " + typ
				if typ == "keys" {
					content = "key"
				}

				paths = append(paths, "/"+repo+"/config", "/"+repo+"/?create=true", "/"+repo+"/"+typ+"/", "/"+repo+"/"+typ+"/"+id(content))
				paths = append(paths, hostilePaths(repo, typ, id(content))...)
			}
		}

		headers := []string{
			length(4),
			length(4) + "X-HTTP-Method-Override: DELETE\r\n",
			length(4) + "Destination: /s/mine/config\r\n",
			length(4) + "Content-Range: bytes 0-3/4\r\n",
			"Transfer-Encoding: chunked\r\n",
		}

		// The order may matter, so it changes. The log says which one it was.
		seed := rand.Uint64()
		t.Logf("seed %d", seed)
		rnd := rand.New(rand.NewPCG(seed, 0))

		var requests []string

		for _, path := range paths {
			for _, method := range methods {
				h := headers[rnd.IntN(len(headers))]
				body := "evil"

				if strings.HasPrefix(h, "Transfer") {
					body = "4\r\nevil\r\n0\r\n\r\n"
				}

				requests = append(requests, method+" "+path+" HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\nConnection: close\r\n"+h+"\r\n"+body)
			}
		}

		rnd.Shuffle(len(requests), func(i, j int) { requests[i], requests[j] = requests[j], requests[i] })

		work := make(chan string)

		var wg sync.WaitGroup

		for range 16 {
			wg.Go(func() {
				for request := range work {
					code := s.raw(t, request)
					if code == 200 || code == 206 {
						method, rest, _ := strings.Cut(request, " ")
						ok := method == "GET" || method == "HEAD" || method == "DELETE" && strings.Contains(rest, "/locks/") ||
							method == "POST" && (strings.HasPrefix(rest, "/s/missing/config ") || strings.HasPrefix(rest, "/s/missing/?create=true "))
						if !ok || !strings.HasPrefix(rest, "/s/mine/") && !strings.HasPrefix(rest, "/s/missing/") {
							t.Errorf("accepted: %q", request)
						}
					}
				}
			})
		}

		for _, r := range requests {
			work <- r
		}

		close(work)
		wg.Wait()

		after := s.tree(t)
		// It had none, so somebody may add one.
		delete(after, "s/missing/config")
		require.Equal(t, before, after)
		t.Logf("%d requests", len(requests))
	})
}

func TestUpload(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		for _, typ := range []string{"data", "index", "locks", "snapshots"} {
			limit := maxSize[typ]
			// More than one read, so that a backend has begun when the end is bad.
			content := strings.Repeat(typ, 10000)
			require.Equal(t, 200, s.add(t, typ, content))

			before := s.tree(t)
			require.Contains(t, before[strings.TrimPrefix(s.file(typ, id(content)), s.root+"/")], content)

			bad := strings.ToUpper(content)

			// The server reads a small rest before it answers.
			tail := ""
			if limit < 1<<20 {
				tail = strings.Repeat("x", int(limit)+1)
			}

			for name, tt := range map[string]struct {
				request string
				code    int
			}{
				"replay":                  {post(typ, id(content), length(len(content)), content), 200},
				"replay with other body":  {post(typ, id(content), length(len(bad)), bad), 403},
				"exists, shorter":         {post(typ, id(content), length(3), "abc"), 403},
				"exists, longer":          {post(typ, id(content), length(len(content)+1), content+"x"), 403},
				"wrong content":           {post(typ, id("new"), length(len(bad)), bad), 400},
				"wrong last byte":         {post(typ, id(content+"y"), length(len(content)+1), content+"x"), 400},
				"part, honest length":     {post(typ, id("new"), length(2), "ne"), 400},
				"empty":                   {post(typ, id(""), length(0), ""), 400},
				"no length":               {post(typ, id("new"), "", "new"), 400},
				"chunked":                 {post(typ, id("new"), "Transfer-Encoding: chunked\r\n", "3\r\nnew\r\n0\r\n\r\n"), 411},
				"chunked and length":      {post(typ, id("new"), length(3)+"Transfer-Encoding: chunked\r\n", "3\r\nbad\r\n0\r\n\r\n"), 411},
				"two lengths":             {post(typ, id("new"), length(3)+length(2), "new"), 400},
				"negative length":         {post(typ, id("new"), length(-1), "new"), 400},
				"too large":               {post(typ, id("new"), length(int(limit)+1), tail), 413},
				"far too large":           {post(typ, id("new"), "Content-Length: 9223372036854775807\r\n", ""), 413},
				"overflow":                {post(typ, id("new"), "Content-Length: 9223372036854775808\r\n", ""), 400},
				"obsolete header folding": {post(typ, id("new"), "Content-Length:\r\n 3\r\n", "bad"), 400},
				"method in lower case":    {strings.Replace(post(typ, id("new"), length(3), "new"), "POST", "post", 1), 403},
			} {
				require.Equal(t, tt.code, s.raw(t, tt.request), "%s: %s", typ, name)
				require.Equal(t, before, s.tree(t), "%s: %s", typ, name)
			}

			// Nobody hears the answer to an aborted upload, so count them.
			aborted := func() float64 {
				return testutil.ToFloat64(s.metrics.requests.WithLabelValues("n", "POST", typ, "400"))
			}

			for _, n := range []int{0, 1, len(content) - 1, len(content)} {
				count := aborted()
				conn, err := net.Dial("tcp", s.addr)
				require.NoError(t, err)
				_, err = io.WriteString(conn, post(typ, id(content+"x"), length(len(content)+1), content[:n]))
				require.NoError(t, err)
				conn.Close()
				require.Eventually(t, func() bool { return aborted() == count+1 }, 20*time.Second, time.Millisecond)
				// The next one must not find what is left of this one.
				require.Equal(t, before, s.tree(t))
			}
		}
	})
}

// TestSameNameAtOnce checks that one of many uploads of an object stores it.
func TestSameNameAtOnce(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		for round := range 5 {
			content := strings.Repeat(strconv.Itoa(round), 1<<20)

			var (
				wg    sync.WaitGroup
				mu    sync.Mutex
				times = map[time.Time]bool{}
			)

			// The last round has no bad ones, one of which could keep out all others.
			for i := range 12 {
				wg.Go(func() {
					body, want := content, []int{200, 503}
					if i%3 == 0 && round < 4 {
						body, want = strings.Repeat("x", len(content)), []int{400, 403, 503}
					}

					code, _ := s.do(t, http.MethodPost, "/s/mine/snapshots/"+id(content), body)
					if !slices.Contains(want, code) {
						t.Errorf("answer %d", code)
					}

					// Before an answer it may still be on its way: rclone writes a local
					// file in place, unlike Jotta.
					if code == 200 {
						st, err := os.Stat(s.file("snapshots", id(content)))
						if err != nil {
							t.Error(err)

							return
						}
						mu.Lock()
						defer mu.Unlock()
						times[st.ModTime()] = true
					}
				})
			}

			wg.Wait()

			if round == 4 {
				require.Len(t, times, 1, "none was stored")

				got, err := os.ReadFile(s.file("snapshots", id(content)))
				require.NoError(t, err)
				require.Equal(t, id(content), id(string(got)))
			}

			code := s.add(t, "snapshots", content)
			require.Equal(t, 200, code)

			st, err := os.Stat(s.file("snapshots", id(content)))
			require.NoError(t, err)

			times[st.ModTime()] = true
			require.Len(t, times, 1, "stored more than once")
		}
	})
}

// TestLostAnswer stores an object, but the answer never arrives.
func TestLostAnswer(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		var lose atomic.Bool

		s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
			if r.Method == http.MethodPost && lose.Load() {
				return cmp.Or(next.Serve(&result{}, r), io.ErrUnexpectedEOF)
			}

			return next.Serve(w, r)
		})

		lose.Store(true)
		require.Equal(t, 502, s.add(t, "index", "a"))
		require.FileExists(t, s.file("index", id("a")))

		lose.Store(false)
		require.Equal(t, 200, s.add(t, "index", "a"), "the client's retry")
	})
}

// TestStorageFails covers answers that do not say that the object is stored.
func TestStorageFails(t *testing.T) {
	s := newSite(t, "disk")

	var (
		code atomic.Int64
		read bool
	)

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if r.Method != http.MethodPost {
			return next.Serve(w, r)
		}

		if read {
			io.Copy(io.Discard, r.Body)
		}

		w.WriteHeader(int(code.Load()))

		return nil
	})

	for _, read = range []bool{true, false} {
		for answer, want := range map[int]int{500: 502, 503: 502, 404: 502, 204: 502, 403: 503, 400: 400, 507: 507} {
			code.Store(int64(answer))
			require.Equal(t, want, s.add(t, "data", "x"), answer)
		}
	}

	code.Store(200)
	require.Equal(t, 502, s.add(t, "data", "x"), "without reading the upload")
}

// TestHeadFails checks that not knowing is not the same as missing.
func TestHeadFails(t *testing.T) {
	s := newSite(t, "disk")

	var posts atomic.Int64

	s.intercept(func(_ http.ResponseWriter, r *http.Request, _ storage) error {
		if r.Method == http.MethodPost {
			posts.Add(1)
		}

		return io.ErrUnexpectedEOF
	})

	require.Equal(t, 502, s.add(t, "data", "x"))
	require.Zero(t, posts.Load())
}

// TestClientLeaves has the client gone once all is sent. The storage still
// finishes, and until then the upload keeps its slot.
func TestClientLeaves(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		reached, proceed := make(chan struct{}), make(chan struct{})

		s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
			if r.Method == http.MethodPost {
				close(reached)

				select {
				case <-proceed:
				case <-r.Context().Done():
					t.Error("the upload was cancelled")
				}
			}

			return next.Serve(w, r)
		})

		conn, err := net.Dial("tcp", s.addr)
		require.NoError(t, err)
		_, err = io.WriteString(conn, post("snapshots", id("x"), length(1), "x"))
		require.NoError(t, err)
		<-reached
		conn.Close()

		for range 20 {
			require.Len(t, s.store.writesTo("mine").slots, 1)
			<-time.After(5 * time.Millisecond)
		}

		close(proceed)
		require.Eventually(t, func() bool { return len(s.store.writesTo("mine").slots) == 0 }, 10*time.Second, time.Millisecond)
		require.FileExists(t, s.file("snapshots", id("x")))
	})
}

// TestLateUpload: the answer to the first upload of a kind is lost. The object
// lands between the retry's look and its upload, or never. A real backup must
// not fail over it.
func TestLateUpload(t *testing.T) {
	for _, typ := range []string{"data", "snapshots", "locks"} {
		for _, lands := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s lands %t", typ, lands), func(t *testing.T) {
				if testing.Short() && (typ != "data" || !lands) {
					t.Skip("the others go the same way")
				}

				lateUpload(t, typ, lands)
			})
		}
	}
}

func lateUpload(t *testing.T, typ string, lands bool) {
	t.Helper()

	s := newSite(t, "rclone")

	var (
		mu    sync.Mutex
		posts int
		held  *http.Request
	)

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/"+typ+"/") {
			return next.Serve(w, r)
		}

		mu.Lock()
		defer mu.Unlock()

		posts++

		if posts == 1 {
			content, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}

			held = r.Clone(context.WithoutCancel(r.Context()))
			held.Body = io.NopCloser(bytes.NewReader(content))

			return io.ErrUnexpectedEOF
		}

		if lands && held != nil && r.URL.Path == held.URL.Path {
			if err := next.Serve(&result{}, held); err != nil {
				t.Error(err)
			}

			held = nil
		}

		return next.Serve(w, r)
	})

	dir, repo := filepath.Join(s.root, "s", "mine"), "rest:"+s.url+"/s/mine/"
	require.NoError(t, os.RemoveAll(dir))
	_, err := runRestic(t, repo, "init")
	require.NoError(t, err)

	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, "file"), []byte("content"), 0o600))
	_, err = runRestic(t, repo, "backup", src)
	require.NoError(t, err)

	rejects := func(reason string) float64 {
		return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason))
	}
	require.InDelta(t, 1, rejects("storage"), 0, "the first try")

	if lands {
		require.Nil(t, held)
		require.InDelta(t, 1, rejects("busy"), 0, "the one that found it")
	}

	out, err := runRestic(t, dir, "snapshots")
	require.NoError(t, err)
	require.Contains(t, out, "1 snapshots")
	_, err = runRestic(t, dir, "check", "--read-data")
	require.NoError(t, err)
}

// TestReplayOfDamaged: a 200 would tell restic to build on what is not there.
func TestReplayOfDamaged(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, s.add(t, "data", "good"))
		require.NoError(t, os.WriteFile(s.file("data", id("good")), []byte("evil"), 0o600))

		before := s.tree(t)
		require.Equal(t, 502, s.add(t, "data", "good"))
		require.Equal(t, before, s.tree(t))
		require.InDelta(t, 1, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "damaged")), 0)
	})
}

// TestReplaySyncs: the first try gave the object its name and then failed. A
// 200 may only follow once that name is known to stay.
func TestReplaySyncs(t *testing.T) {
	s := newSite(t, "disk")

	// A directory that takes a new name, but does not open for the sync.
	shard := filepath.Dir(s.file("data", id("x")))
	require.NoError(t, os.Mkdir(shard, 0o300))

	for range 2 {
		require.Equal(t, 502, s.add(t, "data", "x"))
		require.FileExists(t, s.file("data", id("x")))
	}

	require.NoError(t, os.Chmod(shard, 0o700))
	require.Equal(t, 200, s.add(t, "data", "x"))

	repo := filepath.Join(s.root, "s", "missing")
	require.NoError(t, os.Mkdir(repo, 0o300))

	for range 2 {
		require.Equal(t, 502, first(s.do(t, http.MethodPost, "/s/missing/config", "config")))
		require.FileExists(t, filepath.Join(repo, "config"))
	}

	require.NoError(t, os.Chmod(repo, 0o700))
	require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/missing/config", "config")))
}

// TestInitTable: a client may create a repository, and nobody may change one
// into something that another password opens.
func TestInitTable(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		for actions, want := range map[string]int{`"read"`: 403, `"append"`: 200, `"read","append"`: 200, "": 403} {
			s := newSite(t, backend)
			if s.tailnet.grant(); actions != "" {
				s.tailnet.grant(tailcfg.RawMessage(`{"action":[` + actions + `],"repo":["s/mine","s/missing"]}`))
			}

			send := func(want int, request, body string) {
				t.Helper()

				method, path, _ := strings.Cut(request, " ")
				require.Equal(t, want, first(s.do(t, method, "/s/"+path, body)), "%s: %s", actions, request)
			}
			before := s.tree(t)

			for _, typ := range []string{"data", "index", "locks", "snapshots"} {
				send(403, "POST missing/"+typ+"/"+id("x"), "x")
			}

			send(403, "DELETE missing/locks/"+id("x"), "")
			require.NoDirExists(t, filepath.Join(s.root, "s", "missing"), "only init makes one")

			send(want, "POST missing/?create=true", "")
			send(want, "POST missing/?create=true", "")
			send(want, "POST missing/keys/"+id("key"), "key")
			send(want, "POST missing/keys/"+id("key"), "key")
			send(403, "POST missing/data/"+id("x"), "x")

			if want != 200 {
				send(want, "POST missing/config", "config")
				require.Equal(t, before, s.tree(t))

				continue
			}

			send(400, "POST missing/keys/"+id("other"), "wrong")
			send(400, "POST missing/config", "")
			send(413, "POST missing/keys/"+id("large"), strings.Repeat("x", 64<<10+1))
			send(413, "POST missing/config", strings.Repeat("x", 64<<10+1))
			require.Equal(t, 400, s.raw(t, "POST /s/missing/config HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\nconfig"), "no length")
			require.NoFileExists(t, filepath.Join(s.root, "s", "missing", "config"))

			send(200, "POST missing/config", "config")

			before = s.tree(t)

			send(200, "POST missing/config", "config")

			for _, repo := range []string{"mine", "missing"} {
				send(403, "POST "+repo+"/?create=true", "")
				send(403, "POST "+repo+"/keys/"+id("key"), "key")
				send(403, "POST "+repo+"/keys/"+id("second"), "second")
				send(403, "POST "+repo+"/config", "CONFIG")
				send(403, "POST "+repo+"/config", "longer than before")
				send(403, "DELETE "+repo+"/config", "")
				send(403, "DELETE "+repo+"/keys/"+id("key"), "")
			}

			require.Equal(t, before, s.tree(t))
			send(200, "POST missing/data/"+id("x"), "x")
		}
	})
}

// TestInitNeedsCleanNotFound: a storage that cannot say whether there is a
// config must not open a repository to a second password.
func TestInitNeedsCleanNotFound(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		refused := func(s *site, want int, repo string) {
			t.Helper()

			before := s.tree(t)

			for _, path := range []string{"?create=true", "keys/" + id("key"), "config", "data/" + id("key")} {
				require.Equal(t, want, first(s.do(t, http.MethodPost, "/s/"+repo+"/"+path, "key")), path)
			}

			require.Equal(t, before, s.tree(t))
			require.NoDirExists(t, filepath.Join(s.root, "s", "missing"))
		}

		for name, head := range map[string]func(http.ResponseWriter) error{
			"error": func(http.ResponseWriter) error { return io.ErrUnexpectedEOF },
			"500":   func(w http.ResponseWriter) error { w.WriteHeader(http.StatusInternalServerError); return nil },
			"403":   func(w http.ResponseWriter) error { w.WriteHeader(http.StatusForbidden); return nil },
			"empty": func(http.ResponseWriter) error { return nil },
		} {
			t.Run(name, func(t *testing.T) {
				s := newSite(t, backend)
				s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
					if r.Method == http.MethodHead && r.URL.Path == "/config" {
						return head(w)
					}

					return next.Serve(w, r)
				})
				refused(s, 502, "mine")
				refused(s, 502, "missing")
			})
		}

		t.Run("no access", func(t *testing.T) {
			s := newSite(t, backend)
			dir := filepath.Join(s.root, "s", "mine")
			before := s.tree(t)

			require.NoError(t, os.Chmod(dir, 0))

			for _, path := range []string{"?create=true", "keys/" + id("key"), "config"} {
				require.Equal(t, 502, first(s.do(t, http.MethodPost, "/s/mine/"+path, "key")), path)
			}

			require.NoError(t, os.Chmod(dir, 0o700))
			require.Equal(t, before, s.tree(t))
		})

		if backend == "disk" {
			t.Run("no marker", func(t *testing.T) {
				s := newSite(t, backend)
				require.NoError(t, os.Remove(filepath.Join(s.root, "s", marker)))
				refused(s, 503, "mine")
				refused(s, 503, "missing")
			})
		}
	})
}

// TestInitAtOnce: of many clients that create a repository one wins, and no key
// slips in beside its config.
func TestInitAtOnce(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/missing/?create=true", "")))

		var (
			wg     sync.WaitGroup
			stored atomic.Pointer[string]
		)

		for i := range 12 {
			wg.Go(func() {
				content := strings.Repeat(string(rune('a'+i)), 60<<10)

				switch code, _ := s.do(t, http.MethodPost, "/s/missing/config", content); code {
				case 200:
					if !stored.CompareAndSwap(nil, &content) {
						t.Error("stored more than once")
					}
				case 403, 503:
				default:
					t.Errorf("answer %d", code)
				}
			})
		}

		wg.Wait()

		require.NotNil(t, stored.Load())
		_, got := s.do(t, http.MethodGet, "/s/missing/config", "")
		require.Equal(t, *stored.Load(), got)

		// The look for a config is done, and it is not stored yet.
		s = newSite(t, backend)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/missing/?create=true", "")))

		reached, wait := make(chan struct{}), make(chan struct{})
		proceed := sync.OnceFunc(func() { close(wait) })
		// The server waits for its requests, also after a failure.
		t.Cleanup(proceed)

		s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
			if r.Method == http.MethodPost && r.URL.Path == "/config" {
				close(reached)
				<-wait
			}

			return next.Serve(w, r)
		})

		answer := make(chan int, 1)
		go func() {
			defer close(answer)

			//nolint:testifylint // fails the test all the same, as the channel closes
			answer <- first(s.do(t, http.MethodPost, "/s/missing/config", "config"))
		}()

		select {
		case <-reached:
		case code := <-answer:
			t.Fatalf("did not get to the storage: %d", code)
		}

		for _, path := range []string{"?create=true", "keys/" + id("key"), "config"} {
			require.Equal(t, 503, first(s.do(t, http.MethodPost, "/s/missing/"+path, "key")), path)
		}

		proceed()
		require.Equal(t, 200, <-answer)
	})
}

// TestConfigCutShort: nobody could replace a part of a config.
func TestConfigCutShort(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/missing/?create=true", "")))

		conn, err := net.Dial("tcp", s.addr)
		require.NoError(t, err)
		_, err = io.WriteString(conn, "POST /s/missing/config HTTP/1.1\r\nHost: x\r\n"+length(6)+"\r\ncon")
		require.NoError(t, err)
		conn.Close()

		require.Eventually(t, func() bool {
			return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "aborted")) == 1
		}, 20*time.Second, time.Millisecond)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/missing/config", "config")))
	})
}

// TestConfigAtOnce: whatever stops a server while it writes a config, nobody
// finds a part of one.
func TestConfigAtOnce(t *testing.T) {
	dir := t.TempDir()
	d, err := newDisk(dir, true, new(sync.Once))
	require.NoError(t, err)

	put := func(content io.Reader) (int, error) {
		var res result

		err := d.Serve(&res, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/config", content))

		return res.status(), err
	}
	files := func() []string {
		names, err := filepath.Glob(filepath.Join(dir, "*"))
		require.NoError(t, err)

		return names
	}

	r, w := io.Pipe()
	done := make(chan error, 1)

	go func() {
		_, err := put(r)
		done <- err
	}()

	for range 2 { // the second write ends once the first is on the disk
		_, err = io.WriteString(w, "con")
		require.NoError(t, err)
	}

	require.Len(t, files(), 1)
	require.Contains(t, files()[0], ".rest-server-temp", "as the README says")
	w.CloseWithError(io.ErrUnexpectedEOF)
	require.ErrorIs(t, <-done, io.ErrUnexpectedEOF)
	require.Empty(t, files())

	for _, tt := range []struct {
		content string
		code    int
	}{{"config", 200}, {"other", 403}} {
		code, err := put(strings.NewReader(tt.content))
		require.NoError(t, err)
		require.Equal(t, tt.code, code)
	}

	require.Equal(t, []string{filepath.Join(dir, "config")}, files())

	content, err := os.ReadFile(files()[0])
	require.NoError(t, err)
	require.Equal(t, "config", string(content))
}

// TestDeadline: waiting for a slot takes from the time of a request, and a
// read has a deadline too.
func TestDeadline(t *testing.T) {
	s := newSite(t, "disk")

	var got sync.Map

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		deadline, _ := r.Context().Deadline()
		got.Store(r.Method, deadline)

		return next.Serve(w, r)
	})

	for range writesInFlight {
		s.store.writesTo("mine").slots <- struct{}{}
	}

	const wait = 300 * time.Millisecond

	start := time.Now()

	time.AfterFunc(wait, func() { <-s.store.writesTo("mine").slots })
	require.Equal(t, 200, s.add(t, "data", "x"))
	require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/data/"+id("x"), "")))

	for method, limit := range map[string]time.Duration{"POST": wait, "GET": time.Minute} {
		deadline, ok := got.Load(method)
		require.True(t, ok)
		require.Less(t, deadline.(time.Time).Sub(start), requestTime+limit, method)
		require.Greater(t, deadline.(time.Time).Sub(start), requestTime-limit, method)
	}
}

func TestLocks(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, s.add(t, "locks", "a"))

		for range 2 { // the second finds none
			code, _ := s.do(t, http.MethodDelete, "/s/mine/locks/"+id("a"), "")
			require.Equal(t, 200, code)
			require.NoFileExists(t, s.file("locks", id("a")))
		}

		// Not while it is on its way in.
		release, err := s.store.writesTo("mine").claim(target{typ: "locks", id: id("a")})
		require.NoError(t, err)
		code, _ := s.do(t, http.MethodDelete, "/s/mine/locks/"+id("a"), "")
		require.Equal(t, 503, code)
		release()
	})
}

// TestSlots fills all slots with uploads that do not end. Others wait.
func TestSlots(t *testing.T) {
	s := newSite(t, "disk")

	var conns []net.Conn

	for i := range writesInFlight {
		conn, err := net.Dial("tcp", s.addr)
		require.NoError(t, err)
		defer conn.Close()

		_, err = io.WriteString(conn, post("data", id(strconv.Itoa(i)), length(1), ""))
		require.NoError(t, err)

		conns = append(conns, conn)
	}

	require.Eventually(t, func() bool { return len(s.store.writesTo("mine").slots) == writesInFlight }, 10*time.Second, time.Millisecond)

	answer := make(chan int, 1)
	go func() {
		defer close(answer)

		//nolint:testifylint // fails the test all the same, as the channel closes
		answer <- s.add(t, "data", "late")
	}()

	select {
	case code := <-answer:
		t.Fatalf("did not wait: %d", code)
	case <-time.After(100 * time.Millisecond):
	}

	_, err := io.WriteString(conns[0], "0")
	require.NoError(t, err)

	resp, err := http.ReadResponse(bufio.NewReader(conns[0]), nil)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, 200, <-answer)
}
