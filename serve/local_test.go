package serve

import (
	"context"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// newLocal serves the local socket of s, on an address that the helpers of a
// site can dial.
func newLocal(t *testing.T, s *site, opts ...func(*http.Server)) *site {
	t.Helper()

	srv := httptest.NewUnstartedServer(nil)
	srv.Config = httpServer(s.Local(nil), s.log)

	for _, opt := range opts {
		opt(srv.Config)
	}

	srv.Start()
	t.Cleanup(srv.Close)

	return &site{url: srv.URL, addr: srv.Listener.Addr().String(), root: s.root}
}

// hold asks for a hold on "mine" and returns at once. The answer comes when it is taken.
func (s *site) hold(t *testing.T) (answer <-chan int, hangUp func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/-/hold/n/s/mine", nil)
	require.NoError(t, err)

	codes := make(chan int, 1)

	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			close(codes)

			return
		}
		defer resp.Body.Close()

		codes <- resp.StatusCode

		// Until one of the two ends it.
		io.Copy(io.Discard, resp.Body)
		close(codes)
	}()

	return codes, cancel
}

// held waits until it has the hold.
func (s *site) held(t *testing.T) (hangUp func()) {
	t.Helper()

	answer, hangUp := s.hold(t)
	require.Equal(t, 200, <-answer)

	return hangUp
}

// block stops the requests for which match is true, until proceed or the end of
// the test.
func (s *site) block(t *testing.T, match func(*http.Request) bool) (reached <-chan struct{}, proceed func()) {
	t.Helper()

	arrived, wait := make(chan struct{}, 100), make(chan struct{})
	proceed = sync.OnceFunc(func() { close(wait) })
	// The server waits for its requests, also after a failure.
	t.Cleanup(proceed)

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if match(r) {
			arrived <- struct{}{}

			<-wait
		}

		return next.Serve(w, r)
	})

	return arrived, proceed
}

func uploadOf(content string) func(*http.Request) bool {
	return func(r *http.Request) bool { return r.Method == http.MethodPost && r.URL.Path == "/data/"+id(content) }
}

// isClosed says whether a hold stands or waits.
func isClosed(w *writes) bool {
	if !w.uploads.TryAcquire(1) {
		return true
	}

	w.uploads.Release(1)

	return false
}

func (s *site) rejected(reason string) float64 {
	return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason))
}

// TestLocalAccess sends every method to every kind of path, with and without a
// hold.
func TestLocalAccess(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)
		types := []string{"data", "index", "keys", "locks", "snapshots"}

		for _, held := range []bool{false, true} {
			if held {
				local.held(t)
			}

			want := map[string]int{"GET config": 200, "HEAD config": 200}
			for _, typ := range types {
				want["GET "+typ+"/"] = 200
				want["GET "+typ+"/id"] = 200
				want["HEAD "+typ+"/id"] = 200
				want["POST "+typ+"/new"] = 200
				want["POST "+typ+"/id"] = 200 // a retry

				if held || typ == "locks" {
					want["DELETE "+typ+"/id"] = 200
					want["DELETE "+typ+"/new"] = 200
				}
			}

			for _, method := range []string{"POST", "DELETE"} {
				delete(want, method+" keys/new")
				delete(want, method+" keys/id")
			}

			paths := []string{"config", "?create=true"}
			for _, typ := range types {
				paths = append(paths, typ+"/", typ+"/id", typ+"/new")
			}

			for _, path := range paths {
				for _, method := range methods {
					for _, typ := range types {
						require.NoError(t, os.MkdirAll(filepath.Dir(s.file(typ, id(typ))), 0o700))
						require.NoError(t, os.WriteFile(s.file(typ, id(typ)), []byte(typ), 0o600))
						require.NoError(t, os.RemoveAll(s.file(typ, id("new"))))
					}

					before := s.tree(t)
					typ, name, _ := strings.Cut(path, "/")

					body := typ
					if name == "new" {
						body = name
					}

					target := strings.NewReplacer("/id", "/"+id(typ), "/new", "/"+id("new")).Replace(path)
					code := local.raw(t, method+" /n/s/mine/"+target+" HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\nConnection: close\r\n"+length(len(body))+"\r\n"+body)

					expected, possible := want[method+" "+path]
					if !possible {
						expected = 403
					}

					if name == "new" && (method == "GET" || method == "HEAD") {
						expected = 404
					}

					require.Equal(t, expected, code, "held %t: %s %s", held, method, path)

					if !possible {
						require.Equal(t, before, s.tree(t), "held %t: %s %s", held, method, path)
					}

					if possible && method == "DELETE" {
						require.NoFileExists(t, s.file(typ, strings.TrimPrefix(target, typ+"/")))
					}
				}
			}

			for _, typ := range []string{"data", "index", "snapshots", "locks", "keys"} {
				require.NoError(t, os.WriteFile(s.file(typ, id(typ)), []byte(typ), 0o600))

				before := s.tree(t)

				for _, body := range []string{strings.ToUpper(typ), "longer than before"} {
					require.Equal(t, 403, first(local.do(t, http.MethodPost, "/n/s/mine/"+typ+"/"+id(typ), body)), typ)
				}

				require.Equal(t, 403, first(local.do(t, http.MethodPost, "/n/s/mine/config", "CONFIG")))
				require.Equal(t, before, s.tree(t))
			}
		}

		// What nobody granted, and what is in the other store.
		require.Equal(t, "config of s/other", second(local.do(t, http.MethodGet, "/n/s/other/config", "")))
		require.Equal(t, "config of side/mine", second(local.do(t, http.MethodGet, "/n/side/mine/config", "")))
		require.Equal(t, 403, first(local.do(t, http.MethodDelete, "/n/s/other/data/"+id("x"), "")), "the hold of another repository")
		require.Equal(t, 403, first(local.do(t, http.MethodDelete, "/n/side/mine/data/"+id("x"), "")), "the hold of another store")
	})
}

func second(_ int, body string) string { return body }

// TestLocalPaths: nothing but one spelling per object gets through, and what is
// not there does not come into being.
func TestLocalPaths(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	require.Equal(t, 200, s.add(t, "locks", "a lock"))

	before := s.tree(t)

	for path, want := range map[string]int{
		"/x/s/mine/config":                        404,
		"/n/x/mine/config":                        404,
		"/n/s/x/config":                           404,
		"/n/s/x/data/":                            404,
		"/s/mine/config":                          400,
		"/n/mine/config":                          400,
		"/debug/":                                 400,
		"/debug/pprof/":                           400,
		"/-/arrivals/x/s/mine/locks":              404,
		"/-/arrivals/n/x/mine/locks":              404,
		"/-/arrivals/n/s/x/locks":                 404,
		"/-/arrivals/n/s/mine":                    400,
		"/-/arrivals/n/s/mine/":                   400,
		"/-/arrivals/n/s/mine/config":             400,
		"/-/arrivals/n/s/mine/locks/":             400,
		"/-/arrivals/n/s/mine/locks?x":            400,
		"/-/arrivals/n/s/mine/?create=true":       400,
		"/-/arrivals/n/s/../s/mine/locks":         400,
		"/-/arrivals/n/s/..%2fs/mine/locks":       400,
		"/-/arrivals/n/s/mine/locks/" + id("a"):   400,
		"/-/hold/n/s/mine":                        403,
		"/metrics?x":                              400,
		"http://x/n/s/mine/config":                400,
		"/n/s/mine/locks/" + id("a lock")[:63]:    400,
		"/n/s/mine/snapshots/../config":           400,
		"/n/s/mine/%63onfig":                      400,
		"/%6e/s/mine/config":                      404,
		"/-/s/mine/config":                        404,
		"/n/s/mine/locks/" + id("a lock") + "?x":  400,
		"/n/s/mine/locks/" + id("a lock") + "%00": 400,
	} {
		require.Equal(t, want, local.raw(t, "GET "+path+" HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\n\r\n"), path)
	}

	for path, want := range map[string]int{
		"/-/hold/x/s/mine":           404,
		"/-/hold/n/x/mine":           404,
		"/-/hold/n/s/missing":        404,
		"/-/hold/n/s/mine/":          400,
		"/-/hold/n/s/mine/config":    400,
		"/-/hold/n/s":                400,
		"/-/hold/n/s/..":             400,
		"/-/hold/n/s/mine?x":         400,
		"/-/hold/":                   400,
		"/-/arrivals/n/s/mine/locks": 403,
	} {
		require.Equal(t, want, local.raw(t, "POST "+path+" HTTP/1.1\r\nHost: x\r\n"+length(0)+"\r\n"), path)
	}

	require.Equal(t, before, s.tree(t))

	code, got := local.do(t, http.MethodGet, "/metrics", "")
	require.Equal(t, 200, code)
	require.Contains(t, got, "tsrestic_node_up")
	require.NotContains(t, got, `tsrestic_requests_total{code="404"`, "requests on the socket")
}

// TestLocalInit: the socket has the same rules for a new repository as a client.
func TestLocalInit(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)

		require.Equal(t, 403, first(local.do(t, http.MethodPost, "/n/s/missing/data/"+id("x"), "x")))
		require.Equal(t, 403, first(local.do(t, http.MethodDelete, "/n/s/missing/locks/"+id("x"), "")))
		require.NoDirExists(t, filepath.Join(s.root, "s", "missing"))

		repo := "rest:" + local.url + "/n/s/missing/"
		_, err := runRestic(t, repo, "init")
		require.NoError(t, err)

		before := s.tree(t)
		_, err = runRestic(t, repo, "init")
		require.Error(t, err)
		require.Equal(t, before, s.tree(t))
	})
}

// TestLocalUnmounted: no request finds an empty mount point.
func TestLocalUnmounted(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	require.NoError(t, os.Remove(filepath.Join(s.root, "s", marker)))

	before := s.tree(t)

	for _, request := range []string{
		"GET /n/s/mine/config", "GET /n/s/mine/locks/", "POST /n/s/mine/data/" + id("x"), "POST /n/s/missing/?create=true",
		"DELETE /n/s/mine/locks/" + id("x"), "GET /-/arrivals/n/s/mine/locks", "POST /-/hold/n/s/mine",
	} {
		method, path, _ := strings.Cut(request, " ")
		require.Equal(t, 503, first(local.do(t, method, path, "x")), request)
	}

	require.Equal(t, before, s.tree(t))
}

// TestDeleteNeedsHold: a restart ends the hold of a running prune, and clients
// add again. What that prune still wants to delete comes from an old view.
func TestDeleteNeedsHold(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)

		remove := func(local *site, content string) int {
			return first(local.do(t, http.MethodDelete, "/n/s/mine/data/"+id(content), ""))
		}

		for _, content := range []string{"a", "b"} {
			require.Equal(t, 200, s.add(t, "data", content))
		}

		require.Equal(t, 403, remove(local, "a"))

		// One that still waits for an upload is not a hold.
		reached, proceed := s.block(t, uploadOf("c"))
		upload := make(chan int, 1)

		go func() {
			//nolint:testifylint // fails the test all the same, by the missing answer
			upload <- s.add(t, "data", "c")
		}()

		<-reached

		answer, hangUp := local.hold(t)

		require.Eventually(t, func() bool { return isClosed(s.store.writesTo("mine")) }, 10*time.Second, time.Millisecond)
		require.Equal(t, 403, remove(local, "a"))
		require.Empty(t, answer)
		proceed()
		require.Equal(t, 200, <-upload)
		require.Equal(t, 200, <-answer)

		require.Equal(t, 200, remove(local, "a"))
		require.NoFileExists(t, s.file("data", id("a")))

		again, err := New(s.conf, prometheus.NewRegistry(), s.log)
		require.NoError(t, err)
		require.Equal(t, 403, remove(newLocal(t, &site{Server: again}), "b"), "after a restart")

		hangUp()
		require.Eventually(t, func() bool { return remove(local, "none") == 403 }, 10*time.Second, time.Millisecond)
		require.Equal(t, 403, remove(local, "b"))
		require.FileExists(t, s.file("data", id("b")))
	})
}

// TestHoldOutlivesTimeouts: a prune takes longer than any other request may. An
// upload that it waits for does too.
func TestHoldOutlivesTimeouts(t *testing.T) {
	const timeout = 50 * time.Millisecond

	s := newSite(t, "disk")
	local := newLocal(t, s, func(srv *http.Server) { srv.ReadTimeout, srv.WriteTimeout = timeout, timeout })
	reached, proceed := s.block(t, uploadOf("x"))
	upload := make(chan int, 1)

	go func() {
		//nolint:testifylint // fails the test all the same, by the missing answer
		upload <- s.add(t, "data", "x")
	}()

	<-reached

	answer, hangUp := local.hold(t)

	stands := func() {
		t.Helper()

		select {
		case code, open := <-answer:
			t.Fatalf("the hold ended: %d, open %t", code, open)
		case <-time.After(10 * timeout):
		}

		require.Equal(t, 503, s.add(t, "data", "y"))
	}

	stands()
	proceed()
	require.Equal(t, 200, <-upload)
	require.Equal(t, 200, <-answer)
	stands()

	require.InDelta(t, 2, s.rejected("held"), 0)
	hangUp()
	require.Eventually(t, func() bool { return s.add(t, "data", "y") == 200 }, 10*time.Second, time.Millisecond)
}

// TestHold: nothing gets added while a hold stands, or while it waits.
func TestHold(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)
		reached, proceed := s.block(t, uploadOf("running"))

		// Its client leaves, and the storage is not done yet.
		conn, err := net.Dial("tcp", s.addr)
		require.NoError(t, err)
		_, err = io.WriteString(conn, post("data", id("running"), length(7), "running"))
		require.NoError(t, err)
		<-reached
		conn.Close()

		refused := func() {
			t.Helper()

			before := s.tree(t)

			for _, path := range []string{"data/" + id("x"), "index/" + id("x"), "snapshots/" + id("x"), "keys/" + id("x"), "config", "?create=true"} {
				count := s.rejected("held")
				require.Equal(t, 503, first(s.do(t, http.MethodPost, "/s/mine/"+path, "x")), path)
				require.InDelta(t, count+1, s.rejected("held"), 0, path)
			}

			require.Equal(t, before, s.tree(t))

			require.Equal(t, 200, s.add(t, "locks", "a lock"))
			require.Equal(t, 200, first(s.do(t, http.MethodDelete, "/s/mine/locks/"+id("a lock"), "")))
			require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/config", "")))
			require.Equal(t, 409, local.raw(t, "POST /-/hold/n/s/mine HTTP/1.1\r\nHost: x\r\n\r\n"))
		}

		// This one gives up before it has the hold.
		_, hangUp := local.hold(t)
		require.Eventually(t, func() bool { return isClosed(s.store.writesTo("mine")) }, 10*time.Second, time.Millisecond)
		refused()
		hangUp()
		require.Eventually(t, func() bool { return s.add(t, "index", "waited") == 200 }, 10*time.Second, time.Millisecond)

		answer, hangUp := local.hold(t)
		require.Eventually(t, func() bool { return isClosed(s.store.writesTo("mine")) }, 10*time.Second, time.Millisecond)
		refused()
		require.Empty(t, answer)
		require.NoFileExists(t, s.file("data", id("running")))
		proceed()
		require.Equal(t, 200, <-answer)
		require.FileExists(t, s.file("data", id("running")))
		refused()

		// The hold is on one repository.
		s.tailnet.grant(`{"action":["read","append"],"repo":["s/*"]}`)
		require.Equal(t, 200, first(s.do(t, http.MethodPost, "/s/other/data/"+id("x"), "x")))

		hangUp()
		require.Eventually(t, func() bool { return s.add(t, "data", "x") == 200 }, 10*time.Second, time.Millisecond)
		local.held(t)
	})
}

// TestHoldWithBody: the server only sees a caller leave once it has read all
// that was sent.
func TestHoldWithBody(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	reached, _ := s.block(t, uploadOf("running"))
	upload, err := net.Dial("tcp", s.addr)
	require.NoError(t, err)
	_, err = io.WriteString(upload, post("data", id("running"), length(7), "running"))
	require.NoError(t, err)
	<-reached
	upload.Close()

	conn, err := net.Dial("tcp", local.addr)
	require.NoError(t, err)
	_, err = io.WriteString(conn, "POST /-/hold/n/s/mine HTTP/1.1\r\nHost: x\r\n"+length(4)+"\r\nbody")
	require.NoError(t, err)

	require.Eventually(t, func() bool { return s.add(t, "data", "x") == 503 }, 10*time.Second, time.Millisecond)
	conn.Close()
	require.Eventually(t, func() bool { return s.add(t, "data", "x") == 200 }, 10*time.Second, time.Millisecond)
}

// TestHoldEndsAfterDelete: a delete that still runs when the hold ends belongs to
// it. Nothing may be added before it is done.
func TestHoldEndsAfterDelete(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	require.Equal(t, 200, s.add(t, "data", "a"))

	reached, proceed := s.block(t, func(r *http.Request) bool {
		return r.Method == http.MethodDelete && r.URL.Path == "/data/"+id("a")
	})
	hangUp := local.held(t)
	deleted := make(chan int, 1)

	go func() {
		//nolint:testifylint // fails the test all the same, by the missing answer
		deleted <- first(local.do(t, http.MethodDelete, "/n/s/mine/data/"+id("a"), ""))
	}()

	<-reached
	hangUp()
	require.Eventually(t, func() bool {
		return first(local.do(t, http.MethodDelete, "/n/s/mine/data/"+id("b"), "")) == 403
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, 503, s.add(t, "data", "b"))
	proceed()
	require.Equal(t, 200, <-deleted)
	require.Eventually(t, func() bool { return s.add(t, "data", "b") == 200 }, 10*time.Second, time.Millisecond)
}

// TestLocalSkipsSlots: clients that fill all slots do not stop a prune.
func TestLocalSkipsSlots(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	for range writesInFlight {
		s.store.writesTo("mine").slots <- struct{}{}
	}

	require.Equal(t, 200, first(local.do(t, http.MethodPost, "/n/s/mine/locks/"+id("x"), "x")))
	require.Equal(t, 200, first(local.do(t, http.MethodDelete, "/n/s/mine/locks/"+id("x"), "")))
	require.Equal(t, 200, first(local.do(t, http.MethodPost, "/n/s/mine/data/"+id("x"), "x")))
}

// TestLocalPrune: restic itself forgets and prunes through the socket, but not
// without a hold.
func TestLocalPrune(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)

		require.NoError(t, os.RemoveAll(filepath.Join(s.root, "s", "mine")))

		client, repo := "rest:"+s.url+"/s/mine/", "rest:"+local.url+"/n/s/mine/"
		_, err := runRestic(t, client, "init")
		require.NoError(t, err)

		src := t.TempDir()
		for _, content := range []string{"first", "second"} {
			require.NoError(t, os.WriteFile(filepath.Join(src, "file"), []byte(content), 0o600))
			_, err = runRestic(t, client, "backup", src)
			require.NoError(t, err)
		}

		before := s.tree(t)
		out, err := runRestic(t, repo, "forget", "--keep-last", "1", "--prune")
		require.Error(t, err)
		require.Contains(t, out, "403 Forbidden")
		require.Equal(t, before, s.tree(t))

		hangUp := local.held(t)
		_, err = runRestic(t, repo, "forget", "--keep-last", "1", "--prune", "--max-unused", "0")
		require.NoError(t, err)

		after := s.tree(t)
		for name := range before {
			if strings.HasPrefix(name, "s/mine/index/") {
				require.NotContains(t, after, name)
			}
		}

		hangUp()
		require.Eventually(t, func() bool { return !isClosed(s.store.writesTo("mine")) }, 10*time.Second, time.Millisecond)

		out, err = runRestic(t, client, "snapshots")
		require.NoError(t, err)
		require.Contains(t, out, "1 snapshots")

		for _, args := range [][]string{{"check", "--read-data"}, {"backup", src}} {
			_, err = runRestic(t, client, args...)
			require.NoError(t, err)
		}
	})
}

func TestArrivals(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)

		type arrival struct {
			Name string    `json:"name"`
			Size int64     `json:"size"`
			Time time.Time `json:"time"`
		}

		for _, typ := range []string{"data", "index", "keys", "locks", "snapshots"} {
			require.Equal(t, "[]", second(local.do(t, http.MethodGet, "/-/arrivals/n/s/mine/"+typ, "")))

			want := map[string]arrival{}

			for i, content := range []string{"a", "bc", "def"} {
				at := time.Date(2001, 2, 3, 4, 5, i, 123456789, time.UTC)
				file := s.file(typ, id(content))
				require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o700))
				require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
				require.NoError(t, os.Chtimes(file, at, at))

				want[id(content)] = arrival{id(content), int64(len(content)), at}
			}

			code, body := local.do(t, http.MethodGet, "/-/arrivals/n/s/mine/"+typ, "")
			require.Equal(t, 200, code)

			var list []arrival

			require.NoError(t, json.Unmarshal([]byte(body), &list))
			require.Len(t, list, len(want))

			for _, a := range list {
				a.Time = a.Time.UTC()
				require.Equal(t, want[a.Name], a)
			}
		}

		// It is the server's time, whatever a client claims in a snapshot.
		start := time.Now().Add(-time.Second)

		require.Equal(t, 200, s.add(t, "snapshots", "new"))

		_, body := local.do(t, http.MethodGet, "/-/arrivals/n/s/mine/snapshots", "")

		var list []arrival

		require.NoError(t, json.Unmarshal([]byte(body), &list))

		for _, a := range list {
			if a.Name == id("new") {
				require.WithinRange(t, a.Time, start, time.Now().Add(time.Second))
			}
		}

		require.Contains(t, body, id("new"))
	})
}

// TestArrivalsBreak: a part of a list must not pass for all of it.
func TestArrivalsBreak(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)
	s.wrap(func(next storage) storage { return breaks{next} })

	require.Zero(t, local.raw(t, "GET /-/arrivals/n/s/mine/snapshots HTTP/1.1\r\nHost: x\r\n\r\n"))
}
