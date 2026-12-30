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
	"slices"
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
	// errID means that the ID of a repository could be a path.
	errID = errors.New("the config of the repository has an ID that restic does not make")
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
	// noteAge is more than a write to a cloud can be late.
	noteAge = 24 * time.Hour
	// retryLock is for a cloud that still lists a lock which is gone.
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
	// lockDir has a file for each lock of restic.
	lockDir string
	// out goes to the client.
	out io.Writer
	log *slog.Logger

	// end stops the run.
	end context.CancelCauseFunc

	mu sync.Mutex
	// unread has each object of which the last read by restic failed.
	unread map[string]bool
	// undeleted has each object of which the last delete by restic failed.
	undeleted map[string]bool
	// sent has each pack that restic sent, and each index until it is stored.
	sent map[string]bool
	// returned has what the first list had, and no good run before.
	returned []returned
	// whole says that all went well up to the last list.
	whole bool
	// wrong is the first answer of the storage that contradicts what is known.
	wrong error

	indexMu sync.Mutex
	// indexChecked says that the storage has listed the index as it is now.
	indexChecked bool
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
	if !wr.tryPrune() {
		return errPruning
	}
	defer wr.pruning.Unlock()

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
		log: n.log.With("repo", t.name()), lockDir: filepath.Join(n.lockDir, t.store, t.repo), unread: map[string]bool{}, undeleted: map[string]bool{}, sent: map[string]bool{},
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

	ctx, p.end = context.WithCancelCause(ctx)
	defer p.end(nil)

	// Those of an earlier run, or this one would wait until they are dead.
	p.removeNotedLocks(ctx, p.log, p.name, p.lockDir)

	if err := p.takeHold(ctx); err != nil {
		return err
	}
	defer p.slot.Release(1)

	closeSocket := func() {}
	defer func() { err = errors.Join(err, p.endHold(ctx, closeSocket)) }()

	if err := p.checkUndo(ctx); err != nil {
		return err
	}

	if err := p.takeInventory(ctx); err != nil {
		return err
	}

	socket, stop, err := p.listen(ctx)
	if err != nil {
		return err
	}

	closeSocket = stop

	if err := p.work(ctx, socket); err != nil {
		return err
	}

	// restic deletes packs last, and nobody has looked since.
	err = p.each(ctx, "data", func(string, int64, time.Time) error { return nil })
	p.whole = err == nil

	return err
}

// endHold lets clients add again once no change of this run is on its way to the
// storage. It returns ahead of that if the storage hangs, because the slot is
// for other repositories too.
func (p *pruner) endHold(ctx context.Context, closeSocket func()) error {
	drained := make(chan error, 1)

	go func() {
		closeSocket()

		// They would keep every client out. At a stop the next start does it.
		if !errors.Is(context.Cause(ctx), errStopping) {
			p.removeNotedLocks(context.WithoutCancel(ctx), p.log, p.name, p.lockDir)
		}

		err := p.endInventory()

		p.writesTo(p.name).uploads.Release(everyUpload)
		p.log.Info("hold ended")

		drained <- err
	}()

	select {
	case err := <-drained:
		return err
	case <-time.After(drainTime):
		return errDraining
	}
}

// takeHold returns with the slot and the hold, once it is the turn of this run
// and no client is at work. Clients would lose a backup to the hold, and must not
// keep the slot from others while they work.
func (p *pruner) takeHold(ctx context.Context) error {
	for left := waitTime; left > 0; {
		start := time.Now()
		if err := p.waitForClients(ctx, left); err != nil {
			return err
		}

		left -= time.Since(start)

		p.sayf("waiting for other prunes")

		if err := p.slot.Acquire(ctx, 1); err != nil {
			return context.Cause(ctx)
		}

		start = time.Now()

		taken, err := p.tryHold(ctx, left)
		if taken {
			p.log.Info("hold taken")

			return nil
		}

		p.slot.Release(1)

		if err != nil {
			return err
		}

		// Clients get in here, also if a lock that is gone stays in the list.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(pollInterval):
		}

		left -= time.Since(start)
	}

	return errClients
}

// tryHold returns false if a client is at work after all. It does not wait long
// for an upload, because one that is stuck would keep the slot from others, and no
// longer than atMost or a request for a list.
func (p *pruner) tryHold(ctx context.Context, atMost time.Duration) (taken bool, err error) {
	uploads := p.writesTo(p.name).uploads

	bounded, cancel := context.WithTimeout(ctx, pollInterval)
	defer cancel()

	// From here on no upload and no lock begins.
	if uploads.Acquire(bounded, everyUpload) != nil {
		return false, context.Cause(ctx)
	}

	// Whoever got one before has an index by now that is about to go. A dead one
	// is left to waitForClients, without the slot.
	look, end := context.WithTimeoutCause(ctx, min(atMost, requestTime), errTooLong)
	defer end()

	live, dead, err := p.lockTimes(look)
	if err == nil && live+len(dead) == 0 {
		p.writesTo(p.name).held()

		return true, nil
	}

	uploads.Release(everyUpload)

	return false, err
}

// work is what restic does.
func (p *pruner) work(ctx context.Context, socket string) error {
	p.removeCheckCaches()

	if err := p.checkID(ctx, socket); err != nil {
		return err
	}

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
	if err := p.restic(ctx, socket, p.out, "prune", retryLock); err != nil {
		return err
	}

	return p.deleteAgain(ctx)
}

// deleteAgain deletes the packs that are still there although an earlier run
// deleted them, or could not store them. restic did not get to see them, so its
// check has shown that no backup needs one, and its new index has none.
func (p *pruner) deleteAgain(ctx context.Context) error {
	for _, r := range p.returned {
		if r.typ != "data" {
			continue
		}

		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		if err := p.removeObject(ctx, r.typ, r.name); err != nil {
			return err
		}
	}

	return nil
}

// removeCheckCaches removes what a killed restic check left. The slot makes sure
// that no other one runs.
func (p *pruner) removeCheckCaches() {
	cache := os.Getenv("RESTIC_CACHE_DIR")
	if cache == "" {
		return
	}

	entries, err := os.ReadDir(cache)
	if errors.Is(err, os.ErrNotExist) {
		return
	}

	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "restic-check-cache-") {
			err = errors.Join(err, os.RemoveAll(filepath.Join(cache, e.Name())))
		}
	}

	if err != nil {
		p.log.Warn("the cache of a killed restic check is left", "err", err)
	}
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

// lockTimes counts the locks that are listed, or that a client may still have,
// and returns those that nobody refreshes, with their times. If there are more
// than it may hold, it counts one as live.
func (p *pruner) lockTimes(ctx context.Context) (live int, dead map[string]time.Time, err error) {
	if err := p.checkMounted(); err != nil {
		return 0, nil, err
	}

	dead = map[string]time.Time{}
	seen := map[string]bool{}
	clients := p.writesTo(p.name)
	stored := clients.clientLocks()
	look := func(lock string, _ int64, at time.Time) error {
		if known, ok := stored[lock]; ok {
			at = known
		}

		switch {
		case seen[lock]:
		case !isDead(at):
			live++
		case len(dead) < maxArrivals:
			dead[lock] = at
		default:
			live = max(live, 1)
		}

		if len(seen) < maxArrivals {
			seen[lock] = true
		}

		return nil
	}

	if err := p.each(ctx, typLocks, look); err != nil {
		// Else it says no more than that something was canceled.
		return 0, nil, fmt.Errorf("looking for locks: %w", cmp.Or(context.Cause(ctx), err))
	}

	// After the list, which would lack one that a client stores meanwhile.
	for lock, at := range clients.clientLocks() {
		if err := look(lock, 0, at); err != nil {
			return 0, nil, err
		}
	}

	return live, dead, nil
}

// liveLocks counts the locks, and removes the dead ones. restic unlock would go by
// hostname and PID, which another machine may have too.
func (p *pruner) liveLocks(ctx context.Context) (int, error) {
	live, dead, err := p.lockTimes(ctx)
	if err != nil {
		return 0, err
	}

	for lock, at := range dead {
		p.sayf("removing the dead lock %s of %s", lock, at.Format(time.RFC3339))

		p.writesTo(p.name).expire(lock)

		if err := p.removeObject(ctx, typLocks, lock); err != nil {
			return 0, err
		}
	}

	return live, nil
}

func (p *pruner) removeObject(ctx context.Context, typ, name string) error {
	t, ok := parse("/" + p.target.name() + "/" + typ + "/" + name)
	if !ok {
		return fmt.Errorf("%s/%q: %w", typ, name, errPath)
	}

	ctx, cancel := context.WithTimeout(ctx, requestTime)
	defer cancel()

	return p.remove(ctx, t)
}

// checkID has to come ahead of any other restic. A client chooses the ID, and
// restic names a directory in its cache after it without a look. As a path it would
// lead the clean-up of the cache to the files of others.
func (p *pruner) checkID(ctx context.Context, socket string) error {
	var out bytes.Buffer
	if err := p.restic(ctx, socket, &out, "cat", "config", "--no-cache", "--no-lock"); err != nil {
		return err
	}

	var conf struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(out.Bytes(), &conf); err != nil {
		return fmt.Errorf("reading the config: %w", err)
	}

	if !isID(conf.ID) {
		return errID
	}

	return nil
}

func isID(id string) bool {
	_, ok := keyOf(id)

	return ok && id == strings.ToLower(id)
}

// checkDates compares the time that each snapshot claims with that of its
// arrival, which no client chooses.
func (p *pruner) checkDates(ctx context.Context, socket string) error {
	// Ahead of restic, whose list has no limit of its own.
	arrivals := map[string]time.Time{}

	if err := p.each(ctx, "snapshots", func(name string, _ int64, at time.Time) error {
		arrivals[name] = at
		if len(arrivals) > maxArrivals {
			return errTooMany
		}

		return nil
	}); err != nil {
		return fmt.Errorf("reading arrivals: %w", cmp.Or(context.Cause(ctx), err))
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
	// GOMEMLIMIT is what the server gets. restic needs more for a big repository,
	// and would do little but collect garbage. Settings for restic come from the shell
	// that started the server, and may name another repository or password.
	cmd.Env = append(
		slices.DeleteFunc(os.Environ(), func(v string) bool {
			return strings.HasPrefix(v, "GOMEMLIMIT=") ||
				strings.HasPrefix(v, "RESTIC_") && !strings.HasPrefix(v, "RESTIC_CACHE_DIR=")
		}),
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
		// The kernel prefers it to the server if memory runs out.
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
