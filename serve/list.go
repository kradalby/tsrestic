package serve

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/kradalby/tsrestic/config"
)

// list writes the names and sizes of a type's objects as they come, and with
// arrivals the time of each.
func list(ctx context.Context, w io.Writer, s storage, typ string, arrivals bool) error {
	sep := "["

	if err := s.Each(ctx, typ, func(name string, size int64, at time.Time) error {
		object := struct {
			Name string     `json:"name"`
			Size int64      `json:"size"`
			Time *time.Time `json:"time,omitempty"`
		}{Name: name, Size: size}
		if arrivals {
			object.Time = &at
		}

		blob, err := json.Marshal(object)
		if err != nil {
			return fmt.Errorf("listing %s: %w", typ, err)
		}

		_, err = fmt.Fprintf(w, "%s%s", sep, blob)
		sep = ","

		return err
	}); err != nil {
		return err
	}

	if sep == "[" {
		_, err := io.WriteString(w, "[]")

		return err
	}

	_, err := io.WriteString(w, "]")

	return err
}

// arrivalInterval is how often the arrivals of a store are read. A cloud has to
// list the snapshots of every repository for it.
const arrivalInterval = time.Hour

// watchArrivals keeps the arrival metric of a store. It asks the storage and not
// the uploads, so a repository whose host went quiet has a series after a
// restart too.
func (s *Server) watchArrivals(ctx context.Context, tailnet, store string) {
	tick := time.NewTicker(arrivalInterval)
	defer tick.Stop()

	var repos []string

	for {
		repos = s.readArrivals(ctx, tailnet, store, repos)

		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// readArrivals sets the metric once, and returns the repositories of the store.
// What cannot be read keeps its value. before are the repositories of the last
// time.
func (s *Server) readArrivals(ctx context.Context, tailnet, store string, before []string) []string {
	ctx, cancel := context.WithTimeout(ctx, arrivalInterval)
	defer cancel()

	st := s.stores[tailnet][store]
	log := s.log.With("tailnet", tailnet, "store", store)

	repos, err := st.repositories(ctx)
	if err != nil {
		log.Warn("cannot read arrivals", "err", err)

		return before
	}

	for _, repo := range before {
		if !slices.Contains(repos, repo) {
			s.metrics.arrivals.DeleteLabelValues(tailnet, store, repo)
		}
	}

	for _, repo := range repos {
		switch at, err := st.lastArrival(ctx, repo); {
		case err != nil:
			log.Warn("cannot read arrivals", "repo", repo, "err", err)
		case at.IsZero():
			s.metrics.arrivals.DeleteLabelValues(tailnet, store, repo)
		default:
			s.metrics.arrivals.WithLabelValues(tailnet, store, repo).Set(float64(at.Unix()))
		}
	}

	return repos
}

// repositories returns the names in the store that may be repositories.
func (s *store) repositories(ctx context.Context) ([]string, error) {
	if err := s.checkMounted(); err != nil {
		return nil, err
	}

	names, err := s.repos(ctx)

	return slices.DeleteFunc(names, func(name string) bool { return !config.ValidName(name) }), err
}

// lastArrival returns when the newest snapshot came, or the zero time without any.
func (s *store) lastArrival(ctx context.Context, repo string) (time.Time, error) {
	var newest time.Time

	r, err := s.repository(repo, true)
	if err != nil {
		return newest, err
	}

	err = r.storage.Each(ctx, "snapshots", func(_ string, _ int64, at time.Time) error {
		if at.After(newest) {
			newest = at
		}

		return nil
	})
	if errors.Is(err, errNoRepo) {
		err = nil
	}

	return newest, err
}
