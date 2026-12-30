package serve

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/arl/statsviz"
	"github.com/kradalby/kra/tsauth"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/sync/semaphore"
	"tailscale.com/client/local"
	"tailscale.com/ipn"
	"tailscale.com/tailcfg/peercap"
	"tailscale.com/tsweb"

	"github.com/kradalby/tsrestic/authz"
	"github.com/kradalby/tsrestic/config"
)

const (
	// listV2 is the version of the list API that has sizes.
	listV2 = "application/vnd.x.restic.rest.v2"
	// opsCap opens /metrics and /debug, on every service of the fleet.
	opsCap peercap.Cap = "kradalby.no/cap/ops"
)

// node serves the stores of one tailnet to its callers.
type node struct {
	name    string
	conf    *config.Tailnet
	stores  map[string]*store
	tailnet tsauth.Tailnet
	ops     http.Handler // nil unless the node has ops
	metrics *metrics
	// lockDir has a directory for each store.
	lockDir string
	// pruneSlot and stop are those of the Server.
	pruneSlot *semaphore.Weighted
	stop      <-chan struct{}
	log       *slog.Logger
}

// Node returns the handler for connections that arrive on the node in the named
// tailnet. tailnet is that node's own view of who calls it. Nothing else identifies a
// caller, so only code can put another one here, never the configuration.
func (s *Server) Node(name string, tailnet tsauth.Tailnet) (http.Handler, error) {
	n := &node{
		name:      name,
		conf:      s.conf.Tailnets[name],
		stores:    s.stores[name],
		tailnet:   tailnet,
		metrics:   s.metrics,
		lockDir:   s.lockDir(name),
		pruneSlot: s.pruneSlot,
		stop:      s.stop,
		log:       s.log.With("tailnet", name),
	}

	s.metrics.nodeUp(name, n.up)

	if n.conf.Ops {
		ops, err := opsHandler(tailnet, s.gather, n.log)
		if err != nil {
			return nil, err
		}

		n.ops = ops
	}

	return n, nil
}

func (n *node) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if n.ops != nil && (r.URL.Path == "/metrics" || r.URL.Path == "/debug" || strings.HasPrefix(r.URL.Path, "/debug/")) {
		n.ops.ServeHTTP(w, r)

		return
	}

	t, parsed := parse(r.RequestURI)
	res := &counted{ResponseWriter: w}

	if t.typ == typPrune {
		// Else net/http would read the password of a refused call, to use the
		// connection again.
		w.Header().Set("Connection", "close")
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), requestTime)
		defer cancel()

		r = r.WithContext(ctx)
	}

	// Deferred, because a broken download ends in a panic.
	defer func() { n.metrics.request(n.name, r.Method, t.typ, res.code) }()

	var err error = errPath
	if parsed {
		err = n.serve(res, r, t)
	}

	if err != nil {
		n.metrics.rejects.WithLabelValues(n.name, asRefusal(err).reason).Inc()
		res.refuse(n.log, r, err)
	}
}

func (n *node) serve(w *counted, r *http.Request, t target) error {
	// A web page must not get what the machine of its reader may do. restic sends
	// neither header.
	if site := r.Header.Get("Sec-Fetch-Site"); r.Header.Get("Origin") != "" || site != "" && site != "none" {
		return errBrowser
	}

	// Asked for every request, so that a grant also ends on an open connection.
	who, err := n.tailnet.WhoIs(r.Context(), r.RemoteAddr)
	if errors.Is(err, local.ErrPeerNotFound) {
		return fmt.Errorf("%w: %w", errIdentity, err)
	}

	if err != nil {
		return fmt.Errorf("%w: %w", errWhoIs, err)
	}

	if who == nil || who.Node == nil {
		return errIdentity
	}

	act, possible := action(r.Method, t)
	if err := authz.Check(who.CapMap, peercap.Cap(n.conf.Cap), act, t.name()); err != nil {
		return fmt.Errorf("%w: %s: %w", errCap, who.Node.Name, err)
	}

	if !possible {
		return errRule
	}

	st := n.stores[t.store]
	if st == nil {
		return fmt.Errorf("%w: %s: no such store", errCap, who.Node.Name)
	}

	if act == authz.Prune {
		return n.prune(w, r, st, t, who.Node.Name)
	}

	repo, err := st.repository(t.repo, false)
	if err != nil {
		return fmt.Errorf("%w: %w", errBackend, err)
	}

	stored, err := repo.serve(w, r, t)
	if stored > 0 {
		n.metrics.received.WithLabelValues(n.name, t.store, t.repo, t.typ).Add(float64(stored))
	}

	return err
}

// serve answers a request that is allowed, and returns how much it stored.
func (r *repository) serve(w *counted, req *http.Request, t target) (int64, error) {
	switch req.Method {
	case http.MethodGet, http.MethodHead:
		return 0, r.read(w, req, t)
	case http.MethodDelete:
		return 0, r.remove(req.Context(), t)
	default:
		return r.upload(req, t)
	}
}

// action returns what a request needs, or false for one that no grant allows.
// That one still needs Read, so a stranger learns no more from it.
func action(method string, t target) (authz.Action, bool) {
	switch {
	case method == http.MethodGet || method == http.MethodHead:
		return authz.Read, true
	case method == http.MethodPost && t.typ == typPrune:
		return authz.Prune, true
	case method == http.MethodPost && !t.isList(),
		method == http.MethodDelete && t.typ == typLocks && t.id != "":
		return authz.Append, true
	default:
		return authz.Read, false
	}
}

// read passes on a GET or HEAD.
func (r *repository) read(w *counted, req *http.Request, t target) error {
	switch {
	case t.typ == typCreate, t.typ == typPrune, t.isList() && req.Method != http.MethodGet:
		return errRule
	case t.isList() && req.Header.Get("Accept") != listV2:
		return errListV1
	}

	if err := r.checkMounted(); err != nil {
		return err
	}

	var err error

	if t.isList() {
		w.Header().Set("Content-Type", listV2)
		err = list(req.Context(), w, r, t.typ)
	} else {
		out := t.request(req.Method).WithContext(req.Context())
		if v := req.Header.Get("Range"); v != "" {
			out.Header.Set("Range", v)
		}

		err = r.storage.Serve(w, out)
	}

	return readResult(w, req, err)
}

// readResult says what became of an answer that a storage wrote to w.
func readResult(w *counted, req *http.Request, err error) error {
	switch {
	case w.failed != nil || errors.Is(req.Context().Err(), context.Canceled):
		// The client left. restic does that when it has read enough.
		return nil //nolint:nilerr // not a failure
	case w.code >= http.StatusInternalServerError:
		return fmt.Errorf("%w: %s answered %d", errBackend, req.Method, w.code)
	case w.code != 0 && (err != nil || req.Method == http.MethodGet && w.short()):
		return fmt.Errorf("%w: %w", errCutShort, cmp.Or(err, io.ErrUnexpectedEOF))
	case errors.Is(err, errNoRepo), errors.Is(err, errHeld):
		return err
	case err != nil:
		return fmt.Errorf("%w: %w", errBackend, err)
	default:
		return nil
	}
}

// up says whether the node runs under the name that clients dial. Control
// adds a -1 to a name that is taken.
func (n *node) up() float64 {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st, err := n.tailnet.StatusWithoutPeers(ctx)
	if err != nil || st == nil || st.Self == nil || st.BackendState != ipn.Running.String() {
		return 0
	}

	if name, _, _ := strings.Cut(st.Self.DNSName, "."); name != n.conf.Hostname {
		return 0
	}

	return 1
}

// opsHandler serves /metrics and /debug to callers with opsCap.
func opsHandler(tailnet tsauth.Tailnet, gather prometheus.Gatherer, log *slog.Logger) (http.Handler, error) {
	metrics := promhttp.HandlerFor(gather, promhttp.HandlerOpts{})
	mux := http.NewServeMux()
	debug := tsweb.Debugger(mux)
	debug.URL("/metrics", "Metrics (Prometheus)")

	if err := statsviz.Register(mux); err != nil {
		return nil, fmt.Errorf("registering statsviz: %w", err)
	}

	debug.URL("/debug/statsviz", "Statsviz")

	conf := tsauth.Config{Cap: opsCap, Tailnet: tailnet, Log: log}

	admin, err := tsauth.Require(conf, mux)

	conf.Allow = func(c tsauth.Cap) bool { return c.Admin || c.Metrics }
	scrape, err2 := tsauth.Require(conf, metrics)

	if err := errors.Join(err, err2); err != nil {
		return nil, fmt.Errorf("guarding /debug: %w", err)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			scrape.ServeHTTP(w, r)
		} else {
			admin.ServeHTTP(w, r)
		}
	}), nil
}

// counted remembers what became of the answer.
type counted struct {
	http.ResponseWriter

	code    int
	written int64
	failed  error
}

func (c *counted) WriteHeader(code int) {
	c.code = cmp.Or(c.code, code)
	c.ResponseWriter.WriteHeader(code)
}

func (c *counted) Write(p []byte) (int, error) {
	c.code = cmp.Or(c.code, http.StatusOK)

	n, err := c.ResponseWriter.Write(p)
	c.written += int64(n)
	c.failed = cmp.Or(c.failed, err)

	return n, err
}

func (c *counted) short() bool {
	size, err := strconv.ParseInt(c.Header().Get("Content-Length"), 10, 64)

	return err == nil && c.written < size
}

// refuse logs err and answers with it. If an answer is on its way already, only
// a broken connection still says that it is no good.
func (c *counted) refuse(log *slog.Logger, r *http.Request, err error) {
	ref := asRefusal(err)
	// Cut, because the client chooses how long they are.
	request := fmt.Sprintf("%.10s %.250s", r.Method, r.RequestURI)
	log.Warn("refused", "remote", r.RemoteAddr, "request", request, "code", ref.code, "err", err)

	if c.code != 0 {
		panic(http.ErrAbortHandler)
	}

	http.Error(c, ref.text, ref.code)
}

type metrics struct {
	reg      prometheus.Registerer
	requests *prometheus.CounterVec
	rejects  *prometheus.CounterVec
	received *prometheus.CounterVec
	arrivals *prometheus.GaugeVec
	pruned   *prometheus.GaugeVec
	prunedAt *prometheus.GaugeVec
}

func newMetrics(reg prometheus.Registerer) *metrics {
	labels := []string{"tailnet", "store", "repo", "type"}
	m := &metrics{
		reg: reg,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tsrestic_requests_total", Help: "Requests for repositories.",
		}, []string{"tailnet", "method", "type", "code"}),
		rejects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tsrestic_rejects_total", Help: "Requests that were refused or failed.",
		}, []string{"tailnet", "reason"}),
		received: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tsrestic_received_bytes_total", Help: "Bytes of stored objects.",
		}, labels),
		arrivals: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tsrestic_snapshot_arrival_timestamp_seconds", Help: "When the newest snapshot of a repository arrived.",
		}, labels[:3]),
		pruned: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tsrestic_prune_success", Help: "Whether the last prune since the start of the server went well.",
		}, labels[:3]),
		prunedAt: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tsrestic_prune_last_run_timestamp_seconds", Help: "When the last prune since the start of the server ended.",
		}, labels[:3]),
	}
	reg.MustRegister(m.requests, m.rejects, m.received, m.arrivals, m.pruned, m.prunedAt)

	return m
}

func (m *metrics) nodeUp(tailnet string, up func() float64) {
	m.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "tsrestic_node_up", Help: "Whether the node in the tailnet runs under its wanted name.",
		ConstLabels: prometheus.Labels{"tailnet": tailnet},
	}, up))
}

// addTailnet creates every series of the rejects, so that a missing one means a
// fault.
func (m *metrics) addTailnet(tailnet string) {
	for _, r := range refusals {
		m.rejects.WithLabelValues(tailnet, r.reason)
	}
}

// request counts one request. What the client made up counts as other, or it
// could create series without end.
func (m *metrics) request(tailnet, method, typ string, code int) {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodDelete:
	default:
		method = "other"
	}

	m.requests.WithLabelValues(tailnet, method, cmp.Or(typ, "other"), strconv.Itoa(cmp.Or(code, http.StatusOK))).Inc()
}
