package serve

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/prune"
)

var (
	// errNoUndo means that there is no way back from a bad prune.
	errNoUndo = errors.New("no undo")
	// errDates means that the time of a snapshot cannot be trusted, by which
	// restic would choose what goes.
	errDates = errors.New("snapshots with doubtful times")
	// errClients means that clients did not stop in time.
	errClients  = errors.New("clients still have locks")
	errStopping = errors.New("the server stops")
	errGone     = errors.New("the client is gone")
	errTooLong  = errors.New("it takes too long")
	// errTooMany means more than the server may hold in memory for a client.
	errTooMany = errors.New("too much to read")
	// errDraining means that the hold outlasts the run.
	errDraining = errors.New("the storage is still busy with a change")
	errDeletes  = errors.New("the storage did not delete everything")
)

const (
	undoAge = 25 * time.Hour
	// lockAge is more than the 30 minutes after which restic gives up a lock
	// that it could not refresh.
	lockAge = 35 * time.Minute
	// dateGap leaves room for a long backup, whose time is that of its start.
	dateGap = 48 * time.Hour
	// retryLock is for a client that takes a lock just ahead of the hold. The
	// server refuses its uploads, on which it gives up sooner than this.
	retryLock = "--retry-lock=30m"
	// interruptTime is what restic gets to remove its lock.
	interruptTime = 30 * time.Second
	// maxArrivals bounds the names that a client can make the server hold.
	maxArrivals = 100_000
	// sayTime is for a client that is there, but does not read.
	sayTime = time.Minute
)

var (
	pollInterval = time.Minute
	waitTime     = 2 * time.Hour
	// runTime ends a run that hangs or waits, or nobody could add to the
	// repository again.
	runTime = 24 * time.Hour
	// drainTime is less than what stopTime leaves after interruptTime.
	drainTime = 20 * time.Second
	// maxSnapshots is for the list of restic, in bytes. A client chooses how long
	// the tags in it are.
	maxSnapshots = 64 << 20
)

// pruner deletes the old backups of a repository. A client may have added
// anything to it, so all of it is read first, and any doubt stops the run before
// it deletes. The work is done by restic.
type pruner struct {
	*repository

	target target
	conf   *config.Prune
	// password is in memory only, here and in restic.
	password []byte
	// slot is for one run at a time, because restic needs memory by the size of
	// the repository.
	slot *semaphore.Weighted
	// out goes to the client.
	out io.Writer
	log *slog.Logger

	mu sync.Mutex
	// undeleted has each delete of restic that failed, until one succeeds. restic
	// itself only warns about a pack that stays.
	undeleted map[string]bool
}

// prune runs the prune that is configured for a repository, with the password
// that the client sends. It answers with what the run says.
func (n *node) prune(w *counted, r *http.Request, st *store, t target, caller string) error {
	conf := n.conf.Stores[t.store].Prune[t.repo]

	switch {
	case n.conf.PruneHTTPS && r.TLS == nil:
		return errPlain
	case conf == nil:
		return errNoPrune
	case r.ContentLength > prune.MaxPassword:
		return errTooLarge
	}

	repo, err := st.repository(t.repo, true)
	if err != nil {
		return fmt.Errorf("%w: %w", errBackend, err)
	}

	bounded, cancel := context.WithTimeout(r.Context(), requestTime)
	defer cancel()

	if err := repo.exists(bounded); err != nil {
		return err
	}

	wr := repo.writesTo(t.repo)
	if !wr.pruning.TryLock() {
		return errPruning
	}
	defer wr.pruning.Unlock()

	// The hold of an earlier run, which would keep this one and its slot waiting.
	if !wr.uploads.TryAcquire(1) {
		return errPruning
	}
	wr.uploads.Release(1)

	// It never has to grow, which would leave a copy. Read to the end, or the
	// server would not see the client leave.
	buf := bytes.NewBuffer(make([]byte, 0, prune.MaxPassword+1+bytes.MinRead))
	_, err = buf.ReadFrom(io.LimitReader(r.Body, prune.MaxPassword+1))

	password := buf.Bytes()
	defer clear(password)

	switch {
	case err != nil:
		return fmt.Errorf("%w: %w", errAborted, err)
	case len(password) > prune.MaxPassword:
		return errTooLarge
	case len(bytes.TrimSpace(password)) == 0:
		return errNoPassword
	}

	ctx, end := context.WithCancelCause(context.WithoutCancel(r.Context()))
	defer end(nil)

	go func() {
		select {
		case <-r.Context().Done():
			end(errGone)
		case <-n.stop:
			end(errStopping)
		}
	}()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	out := &stream{w: w, conn: http.NewResponseController(w.ResponseWriter), gone: func() { end(errGone) }}
	p := &pruner{
		repository: repo, target: t, conf: conf, password: password, slot: n.pruneSlot, out: out,
		log: n.log.With("repo", t.name()),
	}

	p.log.Info("prune asked for", "caller", caller)

	last, success := prune.Done, 1.0

	if err := p.run(ctx); err != nil {
		p.log.Error("prune failed", "err", err)

		last, success = fmt.Sprintf("%s\ntsrestic: prune failed", err), 0
	} else {
		p.log.Info("prune done")
	}

	n.metrics.pruned.WithLabelValues(n.name, t.store, t.repo).Set(success)
	n.metrics.prunedAt.WithLabelValues(n.name, t.store, t.repo).SetToCurrentTime()
	fmt.Fprintln(out, last)

	return nil
}

// stream passes on what a run says. It reports no error, or restic would die of
// it and leave its lock. The run ends by gone instead.
type stream struct {
	w      io.Writer
	conn   *http.ResponseController
	gone   func()
	broken bool
}

func (s *stream) Write(p []byte) (int, error) {
	if s.broken {
		return len(p), nil
	}

	deadline := s.conn.SetWriteDeadline(time.Now().Add(sayTime))
	_, err := s.w.Write(p)

	if errors.Join(deadline, err, s.conn.Flush()) != nil {
		s.broken = true
		s.gone()
	}

	return len(p), nil
}

func (p *pruner) sayf(format string, args ...any) {
	fmt.Fprintf(p.out, "tsrestic: "+format+"\n", args...)
}

// run verifies the repository and then deletes the snapshots that no rule keeps,
// with their data. If it fails before it deletes, no snapshot and no data is
// gone.
func (p *pruner) run(ctx context.Context) (err error) {
	ctx, cancel := context.WithTimeoutCause(ctx, runTime, errTooLong)
	defer cancel()

	if err := p.takeSlot(ctx); err != nil {
		return err
	}
	defer p.slot.Release(1)

	if err := p.checkUndo(ctx); err != nil {
		return err
	}

	// From here on no upload begins.
	if err := p.writesTo(p.name).uploads.Acquire(ctx, everyUpload); err != nil {
		return context.Cause(ctx)
	}

	p.log.Info("hold taken")

	closeSocket := func() {}
	defer func() { err = errors.Join(err, p.endHold(closeSocket)) }()

	socket, stop, err := p.listen(ctx)
	if err != nil {
		return err
	}

	closeSocket = stop

	return p.work(ctx, socket)
}

// endHold lets clients add again once no change of this run is on its way to the
// storage. It returns ahead of that if the storage hangs, because the slot is
// for other repositories too.
func (p *pruner) endHold(closeSocket func()) error {
	drained := make(chan struct{})

	go func() {
		defer close(drained)

		closeSocket()
		p.writesTo(p.name).uploads.Release(everyUpload)
		p.log.Info("hold ended")
	}()

	select {
	case <-drained:
		return p.checkDeletes()
	case <-time.After(drainTime):
		return errDraining
	}
}

// takeSlot returns when it is the turn of this run and no client is at work.
// Clients would lose a backup to the hold, and must not keep the slot from
// others while they work.
func (p *pruner) takeSlot(ctx context.Context) error {
	for left := waitTime; ; {
		start := time.Now()
		if err := p.waitForClients(ctx, left); err != nil {
			return err
		}

		left -= time.Since(start)

		p.sayf("waiting for other prunes")

		if err := p.slot.Acquire(ctx, 1); err != nil {
			return context.Cause(ctx)
		}

		// A dead one is left to waitForClients, ahead of the slot.
		locks, err := p.arrivals(ctx, typLocks)
		if err == nil && len(locks) == 0 {
			return nil
		}

		p.slot.Release(1)

		if err != nil {
			return err
		}
	}
}

// work is what restic does.
func (p *pruner) work(ctx context.Context, socket string) error {
	if err := p.checkDates(ctx, socket); err != nil {
		return err
	}

	for _, args := range [][]string{
		// The index may be a client's lie about where the data is.
		{"repair", "index", "--read-all-packs", retryLock},
		// Finds what that index lacks, too: it leaves out packs that it cannot
		// read, without an error. All data each time: a client chooses when a prune
		// runs, and restic may keep a pack that lies in place of a good one.
		{"check", "--read-data", retryLock},
	} {
		if err := p.restic(ctx, socket, p.out, args...); err != nil {
			return err
		}
	}

	// Again, because reading may have taken longer than a ZFS snapshot is kept.
	if err := p.checkUndo(ctx); err != nil {
		return err
	}

	if err := p.restic(ctx, socket, p.out, append([]string{"forget", retryLock}, p.conf.Keep...)...); err != nil {
		return err
	}

	// Not forget --prune, which leaves the rest of a killed run if there is
	// nothing to forget.
	return p.restic(ctx, socket, p.out, "prune", retryLock)
}

// deleted remembers what became of a delete, or that restic stored the object
// again.
func (p *pruner) deleted(t target, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	object := t.typ + "/" + t.id
	if err == nil {
		delete(p.undeleted, object)

		return
	}

	if p.undeleted == nil {
		p.undeleted = map[string]bool{}
	}

	p.undeleted[object] = true
}

func (p *pruner) checkDeletes() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.undeleted) == 0 {
		return nil
	}

	return fmt.Errorf("%w: %d files are left", errDeletes, len(p.undeleted))
}

// checkUndo returns an error unless there is a recent snapshot of the dataset
// that has the repository. A cloud has none.
func (p *pruner) checkUndo(ctx context.Context) error {
	if p.root == "" {
		p.sayf("the only undo is the trash of the cloud")

		return nil
	}

	dataset, err := p.zfs(ctx, "list", "-H", "-o", "name", filepath.Join(p.root, p.name))
	if err != nil {
		return err
	}

	times, err := p.zfs(ctx, "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "creation", "-S", "creation", dataset)
	if err != nil {
		return err
	}

	if times == "" {
		return fmt.Errorf("%w: %s has no snapshot", errNoUndo, dataset)
	}

	newest, _, _ := strings.Cut(times, "\n")

	seconds, err := strconv.ParseInt(newest, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: time of the newest snapshot: %w", errNoUndo, err)
	}

	if age := time.Since(time.Unix(seconds, 0)); age < 0 || age > undoAge {
		return fmt.Errorf("%w: the newest snapshot of %s is %s old", errNoUndo, dataset, age.Round(time.Minute))
	}

	return nil
}

func (p *pruner) zfs(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "zfs", args...)
	cmd.Stderr = p.out

	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%w: zfs %s: %w", errNoUndo, strings.Join(args, " "), err)
	}

	return strings.TrimSpace(string(out)), nil
}

// arrivals returns when the server got each object of a type.
func (p *pruner) arrivals(ctx context.Context, typ string) (map[string]time.Time, error) {
	if err := p.checkMounted(); err != nil {
		return nil, err
	}

	times := map[string]time.Time{}

	if err := p.storage.Each(ctx, typ, func(name string, _ int64, at time.Time) error {
		times[name] = at
		if len(times) > maxArrivals {
			return errTooMany
		}

		return nil
	}); err != nil {
		// Else it says no more than that something was canceled.
		return nil, fmt.Errorf("reading arrivals of %s: %w", typ, cmp.Or(context.Cause(ctx), err))
	}

	return times, nil
}

// waitForClients returns when there is no lock.
func (p *pruner) waitForClients(ctx context.Context, atMost time.Duration) error {
	ctx, cancel := context.WithTimeoutCause(ctx, atMost, errClients)
	defer cancel()

	for {
		live, err := p.liveLocks(ctx)
		if err != nil || live == 0 {
			return err
		}

		p.sayf("waiting for clients: %d locks", live)

		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for clients: %w", context.Cause(ctx))
		case <-time.After(pollInterval):
		}
	}
}

// liveLocks counts the locks, and removes those that nobody refreshes. restic
// unlock would go by hostname and PID, which another machine may have too.
func (p *pruner) liveLocks(ctx context.Context) (int, error) {
	locks, err := p.arrivals(ctx, typLocks)
	if err != nil {
		return 0, err
	}

	live := 0

	for lock, at := range locks {
		if time.Since(at) <= lockAge {
			live++

			continue
		}

		p.sayf("removing the dead lock %s of %s", lock, at.Format(time.RFC3339))

		if err := p.removeLock(ctx, lock); err != nil {
			return 0, err
		}
	}

	return live, nil
}

func (p *pruner) removeLock(ctx context.Context, lock string) error {
	t, ok := parse("/" + p.target.name() + "/" + typLocks + "/" + lock)
	if !ok {
		return fmt.Errorf("lock %q: %w", lock, errPath)
	}

	ctx, cancel := context.WithTimeout(ctx, requestTime)
	defer cancel()

	return p.remove(ctx, t)
}

// checkDates compares the time that each snapshot claims with that of its
// arrival, which no client chooses.
func (p *pruner) checkDates(ctx context.Context, socket string) error {
	// Ahead of restic, whose list has no limit of its own.
	arrivals, err := p.arrivals(ctx, "snapshots")
	if err != nil {
		return err
	}

	listing, tooMany := context.WithCancelCause(ctx)
	defer tooMany(nil)

	out := &capped{full: func() { tooMany(errTooMany) }}
	if err := p.restic(listing, socket, out, "snapshots", "--json", "--no-lock"); err != nil {
		return err
	}

	var snapshots []struct {
		ID   string    `json:"id"`
		Time time.Time `json:"time"`
	}
	if err := json.Unmarshal(out.buf.Bytes(), &snapshots); err != nil {
		return fmt.Errorf("reading snapshots: %w", err)
	}

	doubts := []error{}

	for _, s := range snapshots {
		at, ok := arrivals[s.ID]
		delete(arrivals, s.ID)

		if !ok {
			doubts = append(doubts, fmt.Errorf("%s: the server does not have it", s.ID))
		} else if at.Sub(s.Time).Abs() > dateGap {
			doubts = append(doubts, fmt.Errorf("%s: says %s, arrived %s", s.ID, s.Time.Format(time.RFC3339), at.Format(time.RFC3339)))
		}
	}

	for name := range arrivals {
		doubts = append(doubts, fmt.Errorf("%s: restic does not know it", name))
	}

	if len(doubts) > 0 {
		return fmt.Errorf("%w:\n%w", errDates, errors.Join(doubts...))
	}

	return nil
}

// capped keeps up to maxSnapshots bytes. More ends the run by full.
type capped struct {
	buf  bytes.Buffer
	full func()
}

func (c *capped) Write(p []byte) (int, error) {
	if c.buf.Len()+len(p) > maxSnapshots {
		c.full()

		return len(p), nil
	}

	return c.buf.Write(p)
}

func (p *pruner) restic(ctx context.Context, socket string, stdout io.Writer, args ...string) error {
	p.sayf("restic %s", strings.Join(args, " "))

	cmd := exec.CommandContext(ctx, "restic", args...)
	cmd.Env = append(
		os.Environ(),
		"RESTIC_REPOSITORY=rest:http+unix://"+socket+":/"+p.target.name()+"/",
		// A pipe. Arguments and environment can be read in /proc, and a file is
		// what this server must not have.
		"RESTIC_PASSWORD_FILE=/dev/stdin",
	)
	cmd.Stdin = bytes.NewReader(p.password)
	cmd.Stdout, cmd.Stderr = stdout, p.out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Not a kill at once, or its lock would stay and keep every client out.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGINT) }
	cmd.WaitDelay = interruptTime

	err := cmd.Start()
	if err == nil {
		// The first to go if memory runs out, and not the server.
		oom := fmt.Sprintf("/proc/%d/oom_score_adj", cmd.Process.Pid)
		if err := os.WriteFile(oom, []byte("1000"), 0); err != nil {
			p.log.Warn("the server may be killed in place of restic", "err", err)
		}

		err = cmd.Wait()
	}

	// restic calls it a success when it may not delete a pack.
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}

	if err != nil {
		return fmt.Errorf("restic %s: %w", args[0], err)
	}

	return nil
}
