package serve

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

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
	// Serve answers a request for one object, with a 404 if there is none. An
	// error before the header is out leaves the answer to the caller, one after
	// it means that the answer is cut short.
	Serve(w http.ResponseWriter, r *http.Request) error
	// Each calls visit once for every object of a type.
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
	// locks has when a client stored each lock that it did not remove, because a
	// cloud may leave one out of a list.
	locks map[string]time.Time
	// expired has the locks of clients that a prune removed, and whether there was
	// a hold since.
	expired map[string]bool
	// late says that a client may still finish a backup whose lock expired, and
	// whose packs are gone.
	late bool
	// pruneLocks has those of the prune that runs.
	pruneLocks map[string]bool
	// known has what the storage has to list, or must not, by type.
	known map[string]map[objectKey]fact
	// deleted has the packs that a prune deleted, or could not store. A cloud may
	// delete later than it says, and the next prune must not take them for good until
	// then. No client gets to know. There is no limit, because the prune held far more
	// names.
	deleted map[objectKey]fact
	// forgot is set once a name was too much for known.
	forgot bool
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
	// distrust is set once a prune knows every name. It gets what contradicts that.
	distrust func(error) error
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
	s.mu.Lock()
	defer s.mu.Unlock()

	w := s.writes[repo]
	if w == nil {
		w = &writes{
			slots:   make(chan struct{}, writesInFlight),
			uploads: semaphore.NewWeighted(everyUpload),
			running: map[string]bool{},
			locks:   map[string]time.Time{},

			expired:    map[string]bool{},
			pruneLocks: map[string]bool{},
			known:      noFacts(),
			deleted:    map[objectKey]fact{},
		}

		s.writes[repo] = w
	}

	return w
}

// writesOf returns nil if there are none yet.
func (s *store) writesOf(repo string) *writes {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.writes[repo]
}

// isHeld says whether a prune has the hold, or is about to get it.
func (w *writes) isHeld() bool {
	if !w.uploads.TryAcquire(1) {
		return true
	}

	w.uploads.Release(1)

	return false
}

// tryPrune returns false while a prune runs, or the hold of an earlier one is
// left. The caller has to unlock pruning.
func (w *writes) tryPrune() bool {
	if !w.pruning.TryLock() {
		return false
	}

	if w.isHeld() {
		w.pruning.Unlock()

		return false
	}

	return true
}

// admit lets a client add, unless there is a hold. No lock either: its restic
// would work with an index that the prune is about to replace. To remove a lock
// is always fine.
func (w *writes) admit(ctx context.Context, adds bool) (func(), error) {
	leave := func() {}

	if adds {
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
	object := t.object()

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

// roomForLock returns an error if clients have more locks than the server may
// remember.
func (w *writes) roomForLock() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.locks) >= maxArrivals {
		maps.DeleteFunc(w.locks, func(_ string, at time.Time) bool { return isDead(at) })
	}

	if len(w.locks) >= maxArrivals {
		return fmt.Errorf("%w: %w", errBusy, errTooMany)
	}

	return nil
}

// addLock remembers a lock that is stored.
func (w *writes) addLock(id string, at time.Time, ofPrune bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if ofPrune {
		w.pruneLocks[id] = true
	} else {
		w.locks[id] = at
	}
}

// expire says that a prune removes the lock of a client.
func (w *writes) expire(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.expired) < maxArrivals {
		w.expired[id] = false
	}
}

// held says that a prune has the hold. What clients stored by then is safe, but not
// what one of them adds later without a new lock.
func (w *writes) held() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for lock := range w.expired {
		w.expired[lock] = true
		w.late = true
	}
}

// begin says that a client stored a lock, so it saw what the prune left.
func (w *writes) begin() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.late = false
}

// wake says that a client removes a lock. restic can wake up and refresh one that
// expired: it stores the next, removes this one, and does not notice.
func (w *writes) wake(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.expired[id] {
		return
	}

	w.late = true
	// One of them is the next, and gets refreshed too.
	for lock := range w.locks {
		w.expired[lock] = true
	}
}

func (w *writes) isLate() bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.late
}

// dropLock forgets one, and returns when a client stored it.
func (w *writes) dropLock(id string) (at time.Time, known bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	at, known = w.locks[id]
	delete(w.locks, id)

	return at, known
}

func (w *writes) isPruneLock(id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.pruneLocks[id]
}

// clientLocks returns the locks that clients did not remove.
func (w *writes) clientLocks() map[string]time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()

	return maps.Clone(w.locks)
}

// isDead says whether nobody refreshes a lock. Without a time, or with one ahead,
// nobody can say that.
func isDead(at time.Time) bool { return !at.IsZero() && time.Since(at) > lockAge }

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
		// The repository is new too.
		paths = append(paths, r.root)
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
