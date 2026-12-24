// Package serve is the append-only restic server: it lets a caller add to the
// repositories of its grants, and delete nothing but locks. Only a prune on the
// same machine may delete more, through a socket and while no caller adds.
package serve

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"tailscale.com/tsnet"

	"github.com/kradalby/tsrestic/config"
)

// stopTime is how long running requests get when the server stops.
const stopTime = time.Minute

// Server holds the stores of all tailnets.
type Server struct {
	conf    *config.Config
	stores  map[string]map[string]*store
	limits  limits
	metrics *metrics
	gather  prometheus.Gatherer
	log     *slog.Logger
}

// New opens every store. It listens to nothing yet.
func New(conf *config.Config, reg *prometheus.Registry, log *slog.Logger) (*Server, error) {
	s := &Server{
		conf:    conf,
		stores:  map[string]map[string]*store{},
		limits:  limits{clients: map[client]int{}},
		metrics: newMetrics(reg),
		gather:  reg,
		log:     log,
	}

	for name, t := range conf.Tailnets {
		s.stores[name] = map[string]*store{}

		for store, storeConf := range t.Stores {
			st, err := newStore(storeConf)
			if err != nil {
				return nil, fmt.Errorf("store %s/%s: %w", name, store, err)
			}

			s.stores[name][store] = st
		}

		s.metrics.addTailnet(name)
	}

	return s, nil
}

// Run joins the tailnets and serves until ctx ends or a listener fails.
func (s *Server) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	handlers := map[net.Listener]http.Handler{}

	// Nobody is served before everything is there, so nothing is cut off if
	// something is not.
	local, err := s.listenLocal(ctx)
	if err != nil {
		return err
	}
	defer local.Close()

	handlers[local] = s.Local(ctx.Done())

	for name, t := range s.conf.Tailnets {
		srv, err := s.tsnet(name, t)
		if err != nil {
			return fmt.Errorf("tailnet %s: %w", name, err)
		}
		defer srv.Close()

		ln, err := srv.Listen("tcp", ":80")
		if err != nil {
			return fmt.Errorf("tailnet %s: listening: %w", name, err)
		}

		client, err := srv.LocalClient()
		if err != nil {
			return fmt.Errorf("tailnet %s: %w", name, err)
		}

		h, err := s.Node(name, client)
		if err != nil {
			return fmt.Errorf("tailnet %s: %w", name, err)
		}

		handlers[s.limit(ln, name, client)] = h
	}

	for ln, h := range handlers {
		s.start(ctx, g, ln, h)
	}

	for tailnet, stores := range s.stores {
		for store := range stores {
			g.Go(func() error {
				s.watchArrivals(ctx, tailnet, store)

				return nil
			})
		}
	}

	return g.Wait()
}

func (s *Server) tsnet(name string, t *config.Tailnet) (*tsnet.Server, error) {
	dir := filepath.Join(s.conf.StateDir, "tsnet", name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("creating state: %w", err)
	}

	var key []byte

	if t.AuthKeyFile != "" {
		var err error
		if key, err = os.ReadFile(t.AuthKeyFile); err != nil {
			return nil, fmt.Errorf("reading auth key: %w", err)
		}
	}

	log := s.log.With("tailnet", name)

	// Not ephemeral: such a node is logged out when it stops, and its key is spent.
	return &tsnet.Server{
		Dir:        dir,
		Hostname:   t.Hostname,
		ControlURL: t.ControlURL,
		AuthKey:    strings.TrimSpace(string(key)),
		UserLogf:   func(format string, args ...any) { log.Info(fmt.Sprintf(format, args...)) },
		Logf:       func(format string, args ...any) { log.Debug(fmt.Sprintf(format, args...)) },
	}, nil
}

// listenLocal opens the local socket to the user and the group of the service.
func (s *Server) listenLocal(ctx context.Context) (net.Listener, error) {
	path := s.conf.LocalSocket
	if err := removeStale(ctx, path); err != nil {
		return nil, err
	}

	ln, err := new(net.ListenConfig).Listen(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("opening local socket: %w", err)
	}

	if err := os.Chmod(path, 0o660); err != nil {
		ln.Close()

		return nil, fmt.Errorf("guarding local socket: %w", err)
	}

	return ln, nil
}

var (
	errNotStale = errors.New("not a stale socket")
	errInUse    = errors.New("somebody listens")
)

// removeStale removes what a killed server left, and nothing else: the path is
// only configuration, and this user owns repositories.
func removeStale(ctx context.Context, path string) error {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("local socket: %w", err)
	}

	if st.Mode().Type() != os.ModeSocket {
		return fmt.Errorf("%s: %w", path, errNotStale)
	}

	conn, err := new(net.Dialer).DialContext(ctx, "unix", path)
	if err == nil {
		conn.Close()
	}

	// Any other failure does not say that nobody listens.
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("%s: %w: %w", path, errNotStale, cmp.Or(err, errInUse))
	}

	if err := os.Remove(path); err != nil {
		return fmt.Errorf("local socket: %w", err)
	}

	return nil
}

func (s *Server) start(ctx context.Context, g *errgroup.Group, ln net.Listener, h http.Handler) {
	srv := httpServer(h, s.log)

	g.Go(func() error {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serving on %s: %w", ln.Addr(), err)
		}

		return nil
	})
	g.Go(func() error {
		<-ctx.Done()

		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopTime)
		defer cancel()

		if err := srv.Shutdown(stop); err != nil {
			s.log.Warn("requests cut off", "listener", ln.Addr().String(), "err", err)
			srv.Close()
		}

		return nil
	})
}

func httpServer(h http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Handler:                      h,
		ReadHeaderTimeout:            30 * time.Second,
		ReadTimeout:                  requestTime,
		WriteTimeout:                 requestTime,
		IdleTimeout:                  5 * time.Minute,
		MaxHeaderBytes:               64 << 10,
		DisableGeneralOptionsHandler: true,
		ErrorLog:                     slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}
