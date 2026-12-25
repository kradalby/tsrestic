package serve

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sync/semaphore"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/remote"
)

const (
	writesInFlight = 8
	// marker is a file in the directory of every store. A person makes it, on
	// the disk that belongs there: without it the disk is not mounted, and the
	// empty directory below must not pass for a new store.
	marker = ".tsrestic"
)

// storage holds the objects of one repository. It never replaces one, and
// checks that the content of a new one matches its name.
type storage interface {
	// Serve answers a request for one object. An error before the header is
	// out leaves the answer to the caller, one after it means that the answer is
	// cut short.
	Serve(w http.ResponseWriter, r *http.Request) error
	// Each calls visit for every object of a type.
	Each(ctx context.Context, typ string, visit remote.Visit) error
}

// store is a place for the repositories of one tailnet. Which ones there are,
// only the storage knows.
type store struct {
	// root is the directory of the store. Empty in a cloud.
	root string
	open func(repo string, appendOnly bool) (storage, error)
	// repos returns the names of the directories in it.
	repos func(ctx context.Context) ([]string, error)

	mu sync.Mutex
	// writes has an entry for each repository that somebody wrote to. None goes
	// away, so the grants with append bound how many there are.
	writes map[string]*writes
}

// writes keeps the uploads to one repository apart.
type writes struct {
	slots chan struct{}
	// pruning is locked from the call for a prune to its end.
	pruning sync.Mutex
	// uploads counts what clients add. A prune takes all of it, which is its hold
	// on the repository.
	uploads *semaphore.Weighted

	mu      sync.Mutex
	running map[string]bool
}

func newStore(conf *config.Store) (*store, error) {
	s := &store{root: conf.Path, writes: map[string]*writes{}}

	if conf.Rclone != "" {
		r, err := remote.Open(conf.Rclone)
		if err != nil {
			return nil, err
		}

		s.open = func(repo string, appendOnly bool) (storage, error) { return r.Repo(repo, appendOnly), nil }
		s.repos = r.Repos

		return s, nil
	}

	// It warns once about a disk that cannot sync, and not for every request.
	warned := new(sync.Once)
	s.open = func(repo string, appendOnly bool) (storage, error) {
		return newDisk(filepath.Join(conf.Path, repo), appendOnly, warned)
	}
	s.repos = func(context.Context) ([]string, error) { return directories(conf.Path) }

	return s, nil
}

// repository is one repository for the time of a request. It says nothing
// about whether there is one.
type repository struct {
	*store

	name    string
	storage storage
	// local is set for the server itself and for the restic of a prune. They
	// neither wait for clients nor stop for a hold.
	local bool
}

func (s *store) repository(name string, local bool) (*repository, error) {
	st, err := s.open(name, !local)
	if err != nil {
		return nil, err
	}

	return &repository{store: s, name: name, storage: st, local: local}, nil
}

// writesTo returns the uploads to a repository. Only a write may call it, or
// whoever can read could fill the memory with names.
func (s *store) writesTo(repo string) *writes {
	if s.root == "" {
		// Jotta ignores case, so these are one repository.
		repo = strings.ToLower(repo)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	w := s.writes[repo]
	if w == nil {
		w = &writes{
			slots:   make(chan struct{}, writesInFlight),
			uploads: semaphore.NewWeighted(everyUpload),
			running: map[string]bool{},
		}

		s.writes[repo] = w
	}

	return w
}

// admit lets a client write, unless there is a hold. That does not concern locks:
// without them restic could not tell who else is at work.
func (w *writes) admit(ctx context.Context, t target) (func(), error) {
	leave := func() {}

	if t.typ != typLocks {
		if !w.uploads.TryAcquire(1) {
			return nil, errHeld
		}

		leave = func() { w.uploads.Release(1) }
	}

	select {
	case w.slots <- struct{}{}:
		return func() { <-w.slots; leave() }, nil
	case <-ctx.Done():
		leave()

		return nil, fmt.Errorf("%w: %w", errBusy, ctx.Err())
	}
}

// claim makes sure that one request at a time writes an object. Two uploads
// that both found it missing would else both store it, and the second would
// change its time.
func (w *writes) claim(t target) (func(), error) {
	object := t.typ + "/" + t.id

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.running[object] {
		return nil, errBusy
	}

	w.running[object] = true

	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.running, object)
	}, nil
}

// file is where a local disk has an object.
func (r *repository) file(t target) string {
	if t.typ == "data" {
		return filepath.Join(r.root, r.name, t.typ, t.id[:2], t.id)
	}

	return filepath.Join(r.root, r.name, t.typ, t.id)
}

// checkMounted tells a disk that is not there from a repository without the
// object: restic retries the one and gives up on the other.
func (s *store) checkMounted() error {
	if s.root == "" {
		return nil
	}

	if _, err := os.Stat(filepath.Join(s.root, marker)); err != nil {
		return fmt.Errorf("%w: %w", errUnmounted, err)
	}

	return nil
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

// sync makes sure that an object is still there after a power loss.
func (r *repository) sync(t target) error {
	if r.root == "" {
		return nil
	}

	file := r.file(t)
	paths := []string{filepath.Dir(file)}

	if t.typ == typConfig {
		// rest-server syncs all but this one, and the repository is new too.
		paths = append(paths, file, r.root)
	}

	for _, path := range paths {
		if err := syncPath(path); err != nil {
			return fmt.Errorf("%w: %w", errBackend, err)
		}
	}

	return nil
}

// syncPath takes a file or a directory.
func syncPath(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()

	return d.Sync()
}
