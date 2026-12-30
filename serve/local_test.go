package serve

import (
	"context"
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

	"github.com/stretchr/testify/require"
)

// pruner is one that has the hold on "mine", and has not started anything.
func (s *site) pruner(t *testing.T) *pruner {
	t.Helper()

	repo, err := s.store.repository("mine", true)
	require.NoError(t, err)

	return &pruner{repository: repo, target: target{store: "s", repo: "mine"}, out: io.Discard, log: s.log}
}

// newLocal serves what restic gets to see during a prune, on an address that the
// helpers of a site can dial.
func newLocal(t *testing.T, s *site) *site {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(s.pruner(t).serveLocal))
	t.Cleanup(srv.Close)

	return &site{url: srv.URL, addr: srv.Listener.Addr().String(), root: s.root}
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

// TestLocalAccess sends every method to every kind of path.
func TestLocalAccess(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		local := newLocal(t, s)
		types := []string{"data", "index", "keys", "locks", "snapshots"}

		want := map[string]int{"GET config": 200, "HEAD config": 200}
		for _, typ := range types {
			want["GET "+typ+"/"] = 200
			want["GET "+typ+"/id"] = 200
			want["HEAD "+typ+"/id"] = 200

			if typ != "keys" {
				want["POST "+typ+"/new"] = 200
				want["POST "+typ+"/id"] = 200 // a retry
			}

			if typ != "keys" {
				want["DELETE "+typ+"/id"] = 200
				want["DELETE "+typ+"/new"] = 200
			}
		}

		paths := []string{"config", "?create=true", "?prune=true"}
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
				code := local.raw(t, method+" /s/mine/"+target+" HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\nConnection: close\r\n"+length(len(body))+"\r\n"+body)

				expected, possible := want[method+" "+path]
				if !possible {
					expected = 403
				}

				if name == "new" && (method == "GET" || method == "HEAD") {
					expected = 404
				}

				require.Equal(t, expected, code, "%s %s", method, path)

				if !possible {
					require.Equal(t, before, s.tree(t), "%s %s", method, path)
				}

				if possible && method == "DELETE" {
					require.NoFileExists(t, s.file(typ, strings.TrimPrefix(target, typ+"/")))
				}
			}
		}

		// Nothing replaces what is there.
		for _, typ := range types {
			require.NoError(t, os.WriteFile(s.file(typ, id(typ)), []byte(typ), 0o600))

			before := s.tree(t)

			for _, body := range []string{strings.ToUpper(typ), "longer than before"} {
				require.Equal(t, 403, first(local.do(t, http.MethodPost, "/s/mine/"+typ+"/"+id(typ), body)), typ)
			}

			require.Equal(t, before, s.tree(t))
		}

		// What is not the repository of the prune.
		for path, code := range map[string]int{
			"/s/other/config":                404,
			"/side/mine/config":              404,
			"/s/missing/config":              404,
			"/n/s/mine/config":               400,
			"/s/mine/../other/config":        400,
			"/s/mine/snapshots/../config":    400,
			"/metrics":                       400,
			"/debug/":                        400,
			"/s/mine/locks/" + id("x") + "?": 400,
		} {
			require.Equal(t, code, local.raw(t, "GET "+path+" HTTP/1.1\r\nHost: x\r\n\r\n"), path)
		}
	})
}

// TestLocalUnmounted: no request finds an empty mount point.
func TestLocalUnmounted(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	require.NoError(t, os.Remove(filepath.Join(s.root, "s", marker)))

	before := s.tree(t)

	for _, request := range []string{
		"GET config", "GET locks/", "POST data/" + id("x"), "DELETE locks/" + id("x"), "DELETE data/" + id("y"),
	} {
		method, path, _ := strings.Cut(request, " ")
		require.Equal(t, 503, first(local.do(t, method, "/s/mine/"+path, "x")), request)
	}

	_, _, err := s.pruner(t).lockTimes(t.Context())
	require.ErrorIs(t, err, errUnmounted)
	require.Equal(t, before, s.tree(t))
}

// TestLocalSkipsSlots: clients that fill all slots do not stop a prune.
func TestLocalSkipsSlots(t *testing.T) {
	s := newSite(t, "disk")
	local := newLocal(t, s)

	for range writesInFlight {
		s.store.writesTo("mine").slots <- struct{}{}
	}

	require.Equal(t, 200, first(local.do(t, http.MethodPost, "/s/mine/locks/"+id("x"), "x")))
	require.Equal(t, 200, first(local.do(t, http.MethodDelete, "/s/mine/locks/"+id("x"), "")))
	require.Equal(t, 200, first(local.do(t, http.MethodPost, "/s/mine/data/"+id("x"), "x")))
}

// TestReadBack: restic deletes the old copy once the new one is stored, so an
// answer without the content is no success. The uploads of clients are not read.
func TestReadBack(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		for name, lie := range map[string]func(){
			"nothing": func() {},
			"damaged": func() { require.NoError(t, os.WriteFile(s.file("index", id("damaged")), []byte("damagex"), 0o600)) },
		} {
			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if r.Method == http.MethodPost {
					io.Copy(io.Discard, r.Body)
					lie()

					return nil
				}

				return next.Serve(w, r)
			})

			// The storage of a prune is opened once, so this one has to be new.
			local := newLocal(t, s)
			require.Equal(t, 502, first(local.do(t, http.MethodPost, "/s/mine/index/"+id(name), name)), name)
		}

		require.Equal(t, 200, s.add(t, "data", "of a client"))
	})
}

// TestLocalCloses: the restic that sent a delete may be killed before that is
// done. Nothing may be added until then.
func TestLocalCloses(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "data", "a"))

	run := runDir(t)
	t.Setenv("RUNTIME_DIRECTORY", run)

	reached, proceed := s.block(t, func(r *http.Request) bool { return r.Method == http.MethodDelete })
	ctx, stop := context.WithCancel(t.Context())
	socket, closeSocket, err := s.pruner(t).listen(ctx)
	require.NoError(t, err)

	st, err := os.Stat(filepath.Dir(socket))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), st.Mode().Perm(), "for this user only")

	conn, err := net.Dial("unix", socket)
	require.NoError(t, err)
	_, err = io.WriteString(conn, "DELETE /s/mine/data/"+id("a")+" HTTP/1.1\r\nHost: x\r\n\r\n")
	require.NoError(t, err)
	<-reached
	conn.Close()
	stop()

	closed := make(chan struct{})

	go func() {
		closeSocket()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("does not wait for the delete")
	case <-time.After(300 * time.Millisecond):
	}

	proceed()
	<-closed
	require.NoFileExists(t, s.file("data", id("a")))

	left, err := os.ReadDir(run)
	require.NoError(t, err)
	require.Empty(t, left)
}

// arrivals returns when the storage got each object, as a list says.
func arrivals(ctx context.Context, p *pruner, typ string) (map[string]time.Time, error) {
	times := map[string]time.Time{}
	err := p.storage.Each(ctx, typ, func(name string, _ int64, at time.Time) error {
		times[name] = at

		return nil
	})

	return times, err
}

// TestArrivals: it is the time of the server, whatever a client claims.
func TestArrivals(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		p := s.pruner(t)

		for _, typ := range []string{typLocks, "snapshots"} {
			want := map[string]time.Time{}

			for i, content := range []string{"a", "bc", "def"} {
				at := time.Date(2001, 2, 3, 4, 5, i, 123456789, time.UTC)
				file := s.file(typ, id(content))
				require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
				require.NoError(t, os.Chtimes(file, at, at))

				want[id(content)] = at
			}

			got, err := arrivals(t.Context(), p, typ)
			require.NoError(t, err)
			require.Len(t, got, len(want))

			for name, at := range want {
				require.True(t, at.Equal(got[name]), name)
			}
		}

		start := time.Now().Add(-time.Second)

		require.Equal(t, 200, s.add(t, "snapshots", "new"))

		got, err := arrivals(t.Context(), p, "snapshots")
		require.NoError(t, err)
		require.WithinRange(t, got[id("new")], start, time.Now().Add(time.Second))

		// A part of a list must not pass for all of it.
		s.wrap(func(next storage) storage { return breaks{next} })

		_, err = arrivals(t.Context(), s.pruner(t), "snapshots")
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}
