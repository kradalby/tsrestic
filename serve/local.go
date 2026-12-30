package serve

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// everyUpload is more than there can be at a time.
const everyUpload = math.MaxInt64

// listen opens the repository to the restic of a prune, with the deletes that it
// needs, on a socket that only this user can reach. closeSocket waits for the
// requests that still run. On a disk that hangs that has no end.
func (p *pruner) listen(ctx context.Context) (socket string, closeSocket func(), err error) {
	// systemd removes what a killed server leaves there.
	dir, err := os.MkdirTemp(os.Getenv("RUNTIME_DIRECTORY"), "prune")
	if err != nil {
		return "", nil, fmt.Errorf("opening a socket: %w", err)
	}

	socket = filepath.Join(dir, "sock")

	ln, err := new(net.ListenConfig).Listen(ctx, "unix", socket)
	if err != nil {
		return "", nil, fmt.Errorf("opening a socket: %w", errors.Join(err, os.RemoveAll(dir)))
	}

	srv := httpServer(http.HandlerFunc(p.serveLocal), p.log)

	go srv.Serve(ln) //nolint:errcheck // ends by Shutdown

	return socket, func() {
		srv.Shutdown(context.WithoutCancel(ctx)) //nolint:errcheck // it has no deadline
		os.RemoveAll(dir)
	}, nil
}

func (p *pruner) serveLocal(w http.ResponseWriter, r *http.Request) {
	res := &counted{ResponseWriter: w}

	ctx, cancel := context.WithTimeout(r.Context(), requestTime)
	defer cancel()

	var err error = errPath

	switch t, parsed := parse(r.RequestURI); {
	case !parsed:
	case t.name() != p.target.name():
		err = errNoRepo
	case !localAction(r.Method, t):
		err = errRule
	default:
		err = p.answer(res, r.WithContext(ctx), t)
	}

	if err != nil {
		res.refuse(p.log.With("listener", "local"), r, err)
	}
}

// answer lets restic read, and change what the storage did not contradict.
func (p *pruner) answer(w *counted, r *http.Request, t target) error {
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		_, err := p.serve(w, r, t)

		if r.Method == http.MethodGet {
			p.wasRead(w, t, err)
		}

		return err
	}

	if err := p.mayChange(r.Context(), r.Method, t); err != nil {
		return err
	}

	if t.typ == typLocks && r.Method == http.MethodPost {
		if err := p.noteLock(t.id); err != nil {
			return err
		}
	}

	if r.Method == http.MethodPost && (t.typ == "data" || t.typ == "index") {
		p.mu.Lock()
		p.sent[t.object()] = true
		p.mu.Unlock()
	}

	_, err := p.serve(w, r, t)

	if t.typ == "index" {
		p.indexMu.Lock()
		p.indexChecked = false
		p.indexMu.Unlock()
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if err == nil && t.typ == "index" {
		// Another restic replaces it.
		delete(p.sent, t.object())
	}

	switch {
	case err == nil:
		delete(p.undeleted, t.object())
	case r.Method == http.MethodDelete && t.typ != typLocks:
		p.undeleted[t.object()] = true
	}

	return err
}

// noteLock makes a file with the name of a lock ahead of the lock, for
// removeNotedLocks.
func (p *pruner) noteLock(id string) error {
	err := os.MkdirAll(p.lockDir, 0o700)
	if err == nil {
		err = os.WriteFile(filepath.Join(p.lockDir, id), nil, 0o600)
	}

	if err == nil {
		err = syncPath(p.lockDir)
	}

	if err != nil {
		return fmt.Errorf("noting a lock: %w", err)
	}

	return nil
}

// removeLeftLocks does that for every repository without a prune. dir is that of
// the store.
func (s *store) removeLeftLocks(ctx context.Context, log *slog.Logger, dir string) {
	repos, err := directories(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Warn("cannot look for the locks of prunes", "err", err)
	}

	for _, repo := range repos {
		if ctx.Err() != nil {
			return
		}

		if w := s.writesTo(repo); w.tryPrune() {
			s.removeNotedLocks(ctx, log.With("repo", repo), repo, filepath.Join(dir, repo))
			w.pruning.Unlock()
		}
	}
}

// removeNotedLocks removes the locks that a prune left: restic or the server got
// killed, the storage said that it had deleted one, or it stored one late. So a note
// goes only once it is old and a list lacks the lock.
func (s *store) removeNotedLocks(ctx context.Context, log *slog.Logger, repo, dir string) {
	ctx, cancel := context.WithTimeout(ctx, requestTime)
	defer cancel()

	noted, err := os.ReadDir(dir)
	if len(noted) == 0 && (err == nil || errors.Is(err, os.ErrNotExist)) {
		return
	}

	listed := map[string]bool{}
	for _, note := range noted {
		listed[note.Name()] = false
	}

	var r *repository
	if err == nil {
		r, err = s.repository(repo, true)
	}

	if err == nil {
		err = r.checkMounted()
	}

	if err == nil {
		err = r.each(ctx, typLocks, func(name string, _ int64, _ time.Time) error {
			if _, ok := listed[name]; ok {
				listed[name] = true
			}

			return nil
		})
	}

	if err != nil {
		log.Warn("cannot look for the locks of prunes", "err", err)

		return
	}

	for lock, left := range listed {
		switch {
		case ctx.Err() != nil: // the next start goes on
			return
		case left:
			log.Info("removing the lock that a prune left", "lock", lock)

			err = r.remove(ctx, target{typ: typLocks, id: lock})
		default:
			err = dropNote(filepath.Join(dir, lock))
		}

		if err != nil {
			log.Warn("the lock of a prune stays noted", "lock", lock, "err", err)
		}
	}
}

// dropNote removes a note that is old.
func dropNote(path string) error {
	info, err := os.Stat(path)
	if err != nil || time.Since(info.ModTime()) < noteAge {
		return err
	}

	return os.Remove(path)
}

// localAction says whether restic may send a request during a prune: all that a
// client may, and to delete what it replaces or forgets.
func localAction(method string, t target) bool {
	_, possible := action(method, t)

	return t.typ != typPrune && (possible || method == http.MethodDelete && t.id != "" && t.typ != typKeys)
}
