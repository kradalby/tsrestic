// Package serve is the append-only restic server: it lets a caller add to the
// repositories of its grants, and delete nothing but locks.
package serve

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kradalby/tsrestic/config"
)

// Server holds the stores of all tailnets.
type Server struct {
	conf    *config.Config
	stores  map[string]map[string]*store
	metrics *metrics
	gather  prometheus.Gatherer
	log     *slog.Logger
}

// New opens every store. It listens to nothing yet.
func New(conf *config.Config, reg *prometheus.Registry, log *slog.Logger) (*Server, error) {
	s := &Server{
		conf:    conf,
		stores:  map[string]map[string]*store{},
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
