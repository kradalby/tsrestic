package serve

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"tailscale.com/client/local"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tailcfg"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/remote"
)

func TestIdentity(t *testing.T) {
	s := newSite(t, "disk")
	before := s.tree(t)

	all := func(want int, reason string) {
		t.Helper()

		count := testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason))

		require.Equal(t, want, s.add(t, "data", "x"))

		code, _ := s.do(t, http.MethodGet, "/s/mine/config", "")
		require.Equal(t, want, code)
		require.InDelta(t, count+2, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason)), 0)
	}

	s.tailnet.err = errors.New("no answer")
	all(503, "whois")

	s.tailnet.err = local.ErrPeerNotFound
	all(401, "identity")

	s.tailnet.err, s.tailnet.nobody = nil, true
	all(401, "identity")

	s.tailnet.nobody = false
	s.tailnet.grant()
	all(403, "cap")
	s.tailnet.grant(`{"action":["read","append"],"repo":["s/other"]}`)
	all(403, "cap")
	s.tailnet.grant(`{"action":["read","append"],"repo":["s/mine"]}`, `{"action":["read","append"],"repo":["s/mine"],"read":true}`)
	all(403, "cap")
	s.tailnet.grant(`{"action":["read","append"],"repo":["s/mine"]}`, `nonsense`)
	all(403, "cap")

	s.tailnet.caps = tailcfg.PeerCapMap{"example.com/cap/other": {`{"action":["read","append"],"repo":["s/mine"]}`}}
	all(403, "cap")

	require.Equal(t, before, s.tree(t))
}

// TestWebPage: a page must not get what the machine of its reader may do.
func TestWebPage(t *testing.T) {
	s := newSite(t, "disk")

	for header, code := range map[string]int{
		"Origin: http://example.com": 403, "Origin: null": 403, "Sec-Fetch-Site: cross-site": 403,
		"Sec-Fetch-Site: same-origin": 403, "Sec-Fetch-Site: none": 200,
	} {
		for _, request := range []string{"GET /s/mine/config", "POST /s/mine/data/" + id("x")} {
			require.Equal(t, code, s.raw(t, request+" HTTP/1.1\r\nHost: x\r\n"+header+"\r\nContent-Length: 1\r\n\r\nx"), "%s, %s", request, header)
		}

		if code == 403 {
			require.NoFileExists(t, s.file("data", id("x")))
		} else {
			require.NoError(t, os.Remove(s.file("data", id("x"))))
		}
	}
}

// TestActions sends every method to every kind of path.
func TestActions(t *testing.T) {
	s := newSite(t, "disk")

	// All that a grant can open, and what it takes.
	needs := map[string]string{"GET config": "read", "HEAD config": "read", "DELETE locks/id": "append"}
	for _, typ := range []string{"data", "index", "keys", "locks", "snapshots"} {
		needs["GET "+typ+"/"] = "read"
		needs["GET "+typ+"/id"] = "read"
		needs["HEAD "+typ+"/id"] = "read"
	}

	for _, typ := range []string{"data", "index", "locks", "snapshots"} {
		needs["POST "+typ+"/id"] = "append"
	}

	// What a grant opens only while there is no config.
	frozen := []string{"POST config", "POST keys/id", "POST ?create=true"}

	// No rules are configured, so a call for a prune gets no further than that.
	const prune = "POST ?prune=true"

	// send returns the status, and the reason if the request is refused.
	send := func(method, path, content string) (int, string) {
		t.Helper()

		count := func(reason string) float64 {
			return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason))
		}
		noCap, noRule := count("cap"), count("rule")
		code := s.raw(t, method+" "+path+" HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\nConnection: close\r\n"+length(len(content))+"\r\n"+content)

		switch {
		case count("cap") > noCap:
			return code, "cap"
		case count("rule") > noRule:
			return code, "rule"
		default:
			return code, ""
		}
	}

	const both = `{"action":["read","append"],"repo":["s/mine","s/missing"]}`

	require.NoError(t, os.WriteFile(s.file("keys", id("keys")), []byte("keys"), 0o600))

	for _, typ := range []string{"data", "index", "snapshots"} {
		require.Equal(t, 200, s.add(t, typ, typ))
	}

	for actions, grant := range map[string][]tailcfg.RawMessage{
		"read":        {`{"action":["read"],"repo":["s/mine"]}`},
		"append":      {`{"action":["append"],"repo":["s/mine"]}`},
		"read append": {both},
		"prune":       {`{"action":["prune"],"repo":["s/mine"]}`},
		"read, other": {`{"action":["prune"],"repo":["s/other"]}`, `{"action":["read"],"repo":["s/mine"]}`},
		"":            nil,
	} {
		for _, typ := range []string{"config", "?create=true", "?prune=true", "data", "index", "keys", "locks", "snapshots"} {
			for _, name := range []string{"", "/", "/id"} {
				if (typ == "config" || strings.HasPrefix(typ, "?")) != (name == "") {
					continue
				}

				for _, method := range methods {
					// An earlier request may have removed it.
					s.tailnet.grant(both)
					require.Equal(t, 200, s.add(t, "locks", "locks"))
					s.tailnet.grant(grant...)

					request := method + " " + typ + name
					code, reason := send(method, "/s/mine/"+typ+strings.Replace(name, "id", id(typ), 1), typ)
					need, possible := needs[request]

					refusedFor := "read"
					if slices.Contains(frozen, request) {
						refusedFor = "append"
					}

					if request == prune {
						refusedFor = "prune"
					}

					switch {
					case possible && strings.Contains(actions, need):
						require.Equal(t, 200, code, "%q: %s", actions, request)
						require.Empty(t, reason, "%q: %s", actions, request)
					case !possible && strings.Contains(actions, refusedFor):
						require.Equal(t, 403, code, "%q: %s", actions, request)
						require.Equal(t, "rule", reason, "%q: %s", actions, request)
					default:
						require.Equal(t, 403, code, "%q: %s", actions, request)
						require.Equal(t, "cap", reason, "%q: %s", actions, request)
					}
				}
			}
		}
	}

	// No answer says which repositories exist.
	s.tailnet.grant(both)

	for _, method := range methods {
		for _, repo := range []string{"s/other", "s/unknown", "side/mine", "unknown/mine"} {
			code, reason := send(method, "/"+repo+"/data/"+id("data"), "data")
			require.Equal(t, 403, code, method+" "+repo)
			require.Equal(t, "cap", reason, method+" "+repo)
		}
	}

	for _, repo := range []string{"s/mine", "s/missing"} {
		code, reason := send(http.MethodPut, "/"+repo+"/config", "config")
		require.Equal(t, 403, code, repo)
		require.Equal(t, "rule", reason, repo)
	}
}

// TestGrantEnds changes the grant while a client keeps its connection.
func TestGrantEnds(t *testing.T) {
	s := newSite(t, "disk")
	conn, err := net.Dial("tcp", s.addr)
	require.NoError(t, err)
	defer conn.Close()

	r := bufio.NewReader(conn)
	send := func(content string) int {
		_, err := io.WriteString(conn, post("data", id(content), length(len(content)), content))
		require.NoError(t, err)
		resp, err := http.ReadResponse(r, nil)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)

		return resp.StatusCode
	}

	require.Equal(t, 200, send("a"))
	s.tailnet.grant(`{"action":["read","append"],"repo":["s/other"]}`)
	require.Equal(t, 403, send("b"))
	s.tailnet.grant(`{"action":["read","append"],"repo":["s/mine"]}`)
	require.Equal(t, 200, send("c"))
}

// TestTailnets has the same names on two tailnets. The owner of the second
// allows everything there is, which is only what the second has.
func TestTailnets(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend, func(c *config.Config) {
			side := c.Tailnets["n"].Stores["side"]
			delete(c.Tailnets["n"].Stores, "side")
			c.Tailnets["second"] = &config.Tailnet{Hostname: "n", Cap: testCap, Stores: map[string]*config.Store{"s": side}}
		})

		second := &tailnet{}
		second.grant(`{"action":["read","append"],"repo":["*/*"]}`)
		h, err := s.Node("second", second)
		require.NoError(t, err)

		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)

		there := &site{url: srv.URL}

		_, got := s.do(t, http.MethodGet, "/s/mine/config", "")
		require.Equal(t, "config of s/mine", got)
		_, got = there.do(t, http.MethodGet, "/s/mine/config", "")
		require.Equal(t, "config of side/mine", got)

		before := s.tree(t)

		for path, want := range map[string]int{
			"/s/other/config":                404,
			"/n/mine/config":                 403,
			"/side/mine/config":              403,
			"/s/mine/data/" + id("x"):        200,
			"/s/other/data/" + id("x"):       403,
			"/s/other/?create=true":          200,
			"/s/other/keys/" + id("x"):       200,
			"/side/mine/data/" + id("x"):     403,
			"/n/s/mine/config":               400,
			"/s/../s/mine/data/" + id("x"):   400,
			"/s/..%2fs/mine/data/" + id("x"): 400,
		} {
			method := http.MethodPost
			if strings.HasSuffix(path, "/config") {
				method = http.MethodGet
			}

			require.Equal(t, want, first(there.do(t, method, path, "x")), path)
		}

		after := s.tree(t)
		for _, path := range []string{"side/mine/data/" + id("x")[:2] + "/" + id("x"), "side/other/keys/" + id("x")} {
			require.Contains(t, after, path)
			delete(after, path)
		}

		require.Equal(t, before, after)

		// What a caller may do on one tailnet says nothing about the other.
		second.grant()
		require.Equal(t, 403, there.add(t, "data", "y"))
		require.Equal(t, 200, s.add(t, "data", "y"))
	})
}

func first(code int, _ string) int { return code }

func TestRead(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, s.add(t, "data", "0123456789"))

		get := func(h http.Handler, method, path string, headers ...string) *httptest.ResponseRecorder {
			req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
			for i := 0; i < len(headers); i += 2 {
				req.Header.Set(headers[i], headers[i+1])
			}

			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			return rec
		}

		n, err := New(s.conf, prometheus.NewRegistry(), s.log)
		require.NoError(t, err)
		node, err := n.Node("n", s.tailnet)
		require.NoError(t, err)

		object := "/data/" + id("0123456789")

		for _, h := range []http.Handler{node, http.HandlerFunc(s.pruner(t).serveLocal)} {
			const prefix = "/s/mine"

			rec := get(h, "GET", prefix+object, "Range", "bytes=2-4")
			require.Equal(t, 206, rec.Code)
			require.Equal(t, "234", rec.Body.String())

			rec = get(h, "HEAD", prefix+object)
			require.Equal(t, 200, rec.Code)
			require.Equal(t, "10", rec.Header().Get("Content-Length"))

			rec = get(h, "GET", prefix+"/data/", "Accept", listV2)
			require.JSONEq(t, `[{"name":"`+id("0123456789")+`","size":10}]`, rec.Body.String())
			require.Equal(t, listV2, rec.Header().Get("Content-Type"))

			require.Equal(t, 400, get(h, "GET", prefix+"/data/").Code)
			require.Equal(t, 403, get(h, "HEAD", prefix+"/data/", "Accept", listV2).Code)
			require.Equal(t, 404, get(h, "GET", prefix+"/data/"+id("none")).Code)
		}
	})
}

// TestReadTrouble: what a backend cannot read is not missing, and what it
// calls an empty list may be one that it could not finish.
func TestReadTrouble(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)
		require.Equal(t, 200, s.add(t, "data", "x"))
		require.NoError(t, os.Chmod(s.file("data", id("x")), 0))

		local := newLocal(t, s)
		object, missing := "/data/"+id("x"), "/data/"+id("y")
		faults := 1.0

		// rest-server has its answer out before anyone can look at it.
		want := 502
		if backend == "disk" {
			want = 0
		}

		request := func(path string) string { return "GET " + path + " HTTP/1.1\r\nHost: x\r\n\r\n" }
		require.Equal(t, want, s.raw(t, request("/s/mine"+object)))
		require.Equal(t, want, local.raw(t, request("/s/mine"+object)))
		require.Equal(t, 404, first(s.do(t, http.MethodGet, "/s/mine"+missing, "")))
		require.Equal(t, 404, first(s.do(t, http.MethodHead, "/s/mine"+missing, "")))
		require.Equal(t, 404, first(local.do(t, http.MethodGet, "/s/mine"+missing, "")))

		if backend == "disk" {
			require.NoError(t, os.Remove(filepath.Join(s.root, "s", "mine", "locks")))
			require.Equal(t, 502, first(s.do(t, http.MethodGet, "/s/mine/locks/", "")))
			require.Equal(t, 502, first(local.do(t, http.MethodGet, "/s/mine/locks/", "")))

			faults = 2
		}

		require.InDelta(t, faults, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "storage")), 0)
	})
}

// TestReadFails: what goes wrong while reading is counted, and a part does not
// pass for the whole.
func TestReadFails(t *testing.T) {
	s := newSite(t, "disk")

	var serve func(w http.ResponseWriter) error

	s.intercept(func(w http.ResponseWriter, _ *http.Request, _ storage) error { return serve(w) })

	count := func(reason string) float64 {
		return testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", reason))
	}
	get := func() int { return s.raw(t, "GET /s/mine/config HTTP/1.1\r\nHost: x\r\n\r\n") }

	serve = func(http.ResponseWriter) error { return io.ErrUnexpectedEOF }

	require.Equal(t, 502, get())
	require.InDelta(t, 1, count("storage"), 0)

	serve = func(w http.ResponseWriter) error {
		w.WriteHeader(http.StatusInternalServerError)

		return nil
	}

	require.Zero(t, get())
	require.InDelta(t, 2, count("storage"), 0)

	for i, err := range []error{nil, io.ErrUnexpectedEOF} {
		serve = func(w http.ResponseWriter) error {
			w.Header().Set("Content-Length", "10")
			io.WriteString(w, "part")

			return err
		}

		require.Zero(t, get())
		require.InDelta(t, i+1, count("cut_short"), 0)
	}
}

// breaks lists one object and then fails.
type breaks struct{ storage }

func (breaks) Each(_ context.Context, _ string, visit remote.Visit) error {
	return errors.Join(visit(id("x"), 1, time.Now()), io.ErrUnexpectedEOF)
}

// TestListBreaks: a client must not take a part of a list for all of it. A list
// has no length to compare with.
func TestListBreaks(t *testing.T) {
	s := newSite(t, "disk")
	s.wrap(func(next storage) storage { return breaks{next} })

	require.Zero(t, s.raw(t, "GET /s/mine/data/ HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\n\r\n"))
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.rejects.WithLabelValues("n", "cut_short")), 0)
}

func TestOps(t *testing.T) {
	s := newSite(t, "disk", func(c *config.Config) { c.Tailnets["n"].Ops = true })
	s.tailnet.status = &ipnstate.Status{BackendState: "Running", Self: &ipnstate.PeerStatus{DNSName: "n.example.ts.net."}}

	get := func(path string) int {
		return s.raw(t, "GET "+path+" HTTP/1.1\r\nHost: n.example.ts.net\r\n\r\n")
	}
	grant := func(value tailcfg.RawMessage) {
		s.tailnet.caps = tailcfg.PeerCapMap{testCap: {`{"action":["read","append"],"repo":["s/mine"]}`}}
		if value != "" {
			s.tailnet.caps[opsCap] = []tailcfg.RawMessage{value}
		}
	}

	grant("")
	require.Equal(t, 403, get("/metrics"))
	require.Equal(t, 403, get("/debug/"))
	require.Equal(t, 200, get("/s/mine/config"))

	grant(`{"metrics":true}`)
	require.Equal(t, 200, get("/metrics"))

	for _, path := range []string{"/debug", "/debug/", "/debug/vars", "/%64ebug/vars", "/debug/../metrics", "/debug/../s/mine/config"} {
		require.Equal(t, 403, get(path), path)
	}

	grant(`{"admin":true}`)
	require.Equal(t, 200, get("/debug/"))
	require.Equal(t, 200, get("/debug/statsviz/"))

	s = newSite(t, "disk")
	s.tailnet.caps = tailcfg.PeerCapMap{opsCap: {`{"admin":true}`}}

	require.Equal(t, 400, get("/metrics"), "a tailnet without ops")
	require.Equal(t, 400, get("/debug/"))
}

func TestNodeUp(t *testing.T) {
	s := newSite(t, "disk")
	up := func(want string) {
		t.Helper()
		require.NoError(t, testutil.GatherAndCompare(s.gather, strings.NewReader(
			"# HELP tsrestic_node_up Whether the node in the tailnet runs under its wanted name.\n# TYPE tsrestic_node_up gauge\ntsrestic_node_up{tailnet=\"n\"} "+want+"\n"),
			"tsrestic_node_up"))
	}

	up("0")

	for name, want := range map[string]string{"n.example.ts.net.": "1", "n-1.example.ts.net.": "0", "": "0"} {
		s.tailnet.status = &ipnstate.Status{BackendState: "Running", Self: &ipnstate.PeerStatus{DNSName: name}}
		up(want)
	}

	s.tailnet.status = &ipnstate.Status{BackendState: "NeedsLogin", Self: &ipnstate.PeerStatus{DNSName: "n.example.ts.net."}}
	up("0")
}

func TestMetrics(t *testing.T) {
	s := newSite(t, "disk")

	names := func() map[string]int {
		families, err := s.gather.Gather()
		require.NoError(t, err)

		got := map[string]int{}
		for _, f := range families {
			got[f.GetName()] = len(f.GetMetric())
		}

		return got
	}

	// All but the requests is there before anyone calls.
	require.Equal(t, map[string]int{
		"tsrestic_node_up": 1, "tsrestic_rejects_total": 15,
	}, names())

	// A name that nobody stored anything under gets no series.
	require.Equal(t, 403, first(s.do(t, http.MethodPost, "/s/missing/data/"+id("abc"), "abc")))
	require.NotContains(t, names(), "tsrestic_received_bytes_total")

	require.Equal(t, 200, s.add(t, "data", "abc"))
	require.Equal(t, 200, s.add(t, "data", "abc"))
	require.InDelta(t, 3, testutil.ToFloat64(s.metrics.received.WithLabelValues("n", "s", "mine", "data")), 0)
	require.InDelta(t, 2, testutil.ToFloat64(s.metrics.requests.WithLabelValues("n", "POST", "data", "200")), 0)

	for _, method := range []string{"A", "B", "C"} {
		s.raw(t, method+" /s/mine/config HTTP/1.1\r\nHost: x\r\n\r\n")
		s.raw(t, method+" /"+method+" HTTP/1.1\r\nHost: x\r\n\r\n")
	}

	require.Equal(t, 4, names()["tsrestic_requests_total"])
}
