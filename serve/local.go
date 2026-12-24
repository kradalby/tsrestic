package serve

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// everyUpload is more than there can be at a time.
const everyUpload = math.MaxInt64

// localRE splits off the tailnet, and what is asked if it is not an object. No
// name starts with a dash.
var localRE = regexp.MustCompile(`^/(?:-/(hold|arrivals)/)?([^/]+)(/.*)$`)

// Local serves every repository as /<tailnet>/<store>/<repo>/ with the deletes that
// a prune needs, and /metrics. It asks nobody who they are: the mode of the
// socket decides that. Every hold ends when stop is closed.
func (s *Server) Local(stop <-chan struct{}) http.Handler {
	metrics := promhttp.HandlerFor(s.gather, promhttp.HandlerOpts{})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI == "/metrics" {
			metrics.ServeHTTP(w, r)

			return
		}

		res := &counted{ResponseWriter: w}
		if err := s.serveLocal(res, r, stop); err != nil {
			res.refuse(s.log.With("listener", "local"), r, err)
		}
	})
}

func (s *Server) serveLocal(w *counted, r *http.Request, stop <-chan struct{}) error {
	m := localRE.FindStringSubmatch(r.RequestURI)
	if m == nil {
		return errPath
	}

	question, tailnet, uri := m[1], m[2], m[3]

	// So that one parser has the say about all names.
	switch question {
	case "hold":
		uri += "/" + typConfig
	case "arrivals":
		uri += "/"
	}

	t, parsed := parse(uri)
	if !parsed {
		return errPath
	}

	st := s.stores[tailnet][t.store]
	if st == nil {
		return errNoRepo
	}

	repo, err := st.repository(t.repo, true)
	if err != nil {
		return fmt.Errorf("%w: %w", errBackend, err)
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTime)
	defer cancel()

	bounded := r.WithContext(ctx)

	switch {
	case question == "hold" && r.Method == http.MethodPost:
		if err := repo.exists(ctx); err != nil {
			return err
		}

		return repo.hold(w, r, stop, s.log.With("tailnet", tailnet, "repo", t.name()))
	case question == "arrivals" && r.Method == http.MethodGet:
		return repo.arrivals(w, bounded, t)
	case question != "" || !localAction(r.Method, t):
		return errRule
	default:
		_, err := repo.serve(w, bounded, t)

		return err
	}
}

// localAction says whether the socket allows a request: all that some grant can
// open, and to delete what restic replaces or forgets.
func localAction(method string, t target) bool {
	_, possible := action(method, t)

	return possible || method == http.MethodDelete && t.id != "" && t.typ != typKeys
}

// exists returns an error unless there is a repository.
func (r *repository) exists(ctx context.Context) error {
	if err := r.checkMounted(); err != nil {
		return err
	}

	size, err := r.stat(ctx, target{typ: typConfig})
	if err == nil && size < 0 {
		return errNoRepo
	}

	return err
}

// hold keeps clients from adding to the repository, and allows deletes, until the
// caller hangs up. So nothing is left of it when the caller is killed.
func (r *repository) hold(w *counted, req *http.Request, stop <-chan struct{}, log *slog.Logger) error {
	// The server does not see anyone hang up before it has read everything.
	if _, err := io.Copy(io.Discard, req.Body); err != nil {
		return fmt.Errorf("%w: %w", errAborted, err)
	}

	wr := r.writesTo(r.name)
	if !wr.holder.TryLock() {
		return errHeldTwice
	}
	defer wr.holder.Unlock()

	// A prune takes longer than any other request may.
	conn := http.NewResponseController(w.ResponseWriter)
	if err := errors.Join(conn.SetReadDeadline(time.Time{}), conn.SetWriteDeadline(time.Time{})); err != nil {
		return fmt.Errorf("%w: clearing deadlines: %w", errBackend, err)
	}

	// From here on no upload begins. This fails only if the caller is gone.
	if err := wr.uploads.Acquire(req.Context(), everyUpload); err != nil {
		return nil //nolint:nilerr // nobody is there to hear it
	}
	log.Info("hold taken")
	defer log.Info("hold ended")

	defer wr.uploads.Release(everyUpload)

	wr.deletes.Unlock()
	// Waits for the ones that run, before anyone may add again.
	defer wr.deletes.Lock()

	w.WriteHeader(http.StatusOK)

	if err := conn.Flush(); err != nil {
		return nil //nolint:nilerr // as above
	}

	select {
	case <-req.Context().Done():
	case <-stop:
	}

	return nil
}

// arrivals lists when the server got each object of a type.
func (r *repository) arrivals(w *counted, req *http.Request, t target) error {
	if err := r.checkMounted(); err != nil {
		return err
	}

	w.Header().Set("Content-Type", "application/json")

	return readResult(w, req, list(req.Context(), w, r.storage, t.typ, true))
}
