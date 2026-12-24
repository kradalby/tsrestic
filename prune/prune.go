// Package prune deletes the old backups of a repository. A client may have
// added anything to it, so all of it is read first, and any doubt stops the run
// before it deletes. The work is done by restic, through the local socket of
// the server.
package prune

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kradalby/tsrestic/config"
)

var (
	// ErrInvalid is wrapped by every complaint about the options.
	ErrInvalid = errors.New("invalid options")
	// ErrHoldLost means that clients could add again before restic was done.
	ErrHoldLost = errors.New("the server ended the hold")
	// ErrNoUndo means that there is no way back from a bad prune.
	ErrNoUndo = errors.New("no undo")
	// ErrDates means that the time of a snapshot cannot be trusted, by which
	// restic would choose what goes.
	ErrDates = errors.New("snapshots with doubtful times")
	// ErrBusy means that clients did not stop in time.
	ErrBusy = errors.New("clients still have locks")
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
	stopTime  = 30 * time.Second
)

var (
	pollInterval = time.Minute
	waitTime     = 2 * time.Hour
)

// keepRE has no --keep-last: a client could push out every good snapshot
// with a few new ones.
var keepRE = regexp.MustCompile(`^--keep-(within(-(hourly|daily|weekly|monthly|yearly))?=([0-9]+[ymdh])+|(hourly|daily|weekly|monthly|yearly)=[0-9]+)$`)

// Options say what to prune.
type Options struct {
	Tailnet string
	// Repo is <store>/<repo>.
	Repo         string
	Socket       string
	PasswordFile string
	// UndoPath is a directory on the ZFS dataset of the repository. Empty for a
	// cloud, which has its trash.
	UndoPath string
	// ReadParts is how many runs it takes to read all data.
	ReadParts int
	// Keep are the arguments for restic that say which snapshots stay.
	Keep []string
	Log  *slog.Logger
}

func (o Options) check() error {
	store, repo, _ := strings.Cut(o.Repo, "/")

	switch {
	case !config.ValidName(o.Tailnet):
		return fmt.Errorf("%w: tailnet %q", ErrInvalid, o.Tailnet)
	case !config.ValidName(store) || !config.ValidName(repo):
		return fmt.Errorf("%w: repository %q is not <store>/<repo>", ErrInvalid, o.Repo)
	case o.PasswordFile == "":
		return fmt.Errorf("%w: no password file", ErrInvalid)
	case o.ReadParts < 1:
		return fmt.Errorf("%w: %d parts to read", ErrInvalid, o.ReadParts)
	case len(o.Keep) == 0:
		return fmt.Errorf("%w: no --keep-* rule", ErrInvalid)
	}

	for _, rule := range o.Keep {
		if !keepRE.MatchString(rule) {
			return fmt.Errorf("%w: %q is not a rule by time, like --keep-daily=7 or --keep-within=14d", ErrInvalid, rule)
		}
	}

	return nil
}

// Run verifies a repository and then deletes the snapshots that no rule keeps,
// with their data. If it fails before it deletes, no snapshot and no data is
// gone.
func Run(ctx context.Context, o Options) error {
	if err := o.check(); err != nil {
		return err
	}

	if o.UndoPath == "" {
		o.Log.Warn("no undo path, so the only undo is the trash of a cloud")
	} else if err := checkUndo(ctx, o.UndoPath); err != nil {
		return err
	}

	p := &pruner{Options: o, name: o.Tailnet + "/" + o.Repo, client: &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "unix", o.Socket)
		},
	}}}

	// Before the hold, which would make a running backup fail.
	if err := p.waitForClients(ctx); err != nil {
		return err
	}

	ctx, release, err := p.hold(ctx)
	if err != nil {
		return err
	}
	defer release()

	if err := p.checkDates(ctx); err != nil {
		return err
	}

	for _, args := range [][]string{
		// The index may be a client's lie about where the data is.
		{"repair", "index", "--read-all-packs", retryLock},
		// Finds what that index lacks, too: it leaves out packs that it cannot
		// read, without an error.
		{"check", readData(o.ReadParts, time.Now()), retryLock},
		append([]string{"forget", retryLock}, o.Keep...),
		// Not forget --prune, which leaves the rest of a killed run if there is
		// nothing to forget.
		{"prune", retryLock},
	} {
		if err := p.restic(ctx, os.Stderr, args...); err != nil {
			return err
		}
	}

	return nil
}

// readData takes another part each week.
func readData(parts int, now time.Time) string {
	if parts == 1 {
		return "--read-data"
	}

	week := int(now.Unix() / (7 * 24 * 60 * 60))

	return fmt.Sprintf("--read-data-subset=%d/%d", week%parts+1, parts)
}

// checkUndo returns an error unless there is a recent snapshot of the dataset
// that has path.
func checkUndo(ctx context.Context, path string) error {
	dataset, err := zfs(ctx, "list", "-H", "-o", "name", path)
	if err != nil {
		return err
	}

	times, err := zfs(ctx, "list", "-Hp", "-t", "snapshot", "-d", "1", "-o", "creation", "-S", "creation", dataset)
	if err != nil {
		return err
	}

	if times == "" {
		return fmt.Errorf("%w: %s has no snapshot", ErrNoUndo, dataset)
	}

	newest, _, _ := strings.Cut(times, "\n")

	seconds, err := strconv.ParseInt(newest, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: time of the newest snapshot: %w", ErrNoUndo, err)
	}

	if age := time.Since(time.Unix(seconds, 0)); age < 0 || age > undoAge {
		return fmt.Errorf("%w: the newest snapshot of %s is %s old", ErrNoUndo, dataset, age.Round(time.Minute))
	}

	return nil
}

func zfs(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "zfs", args...)
	cmd.Stderr = os.Stderr

	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%w: zfs %s: %w", ErrNoUndo, strings.Join(args, " "), err)
	}

	return strings.TrimSpace(string(out)), nil
}

type pruner struct {
	Options

	// name is <tailnet>/<store>/<repo>.
	name   string
	client *http.Client
}

// ask has no timeout: the server bounds all but the hold, and that one takes as
// long as the uploads before it.
func (p *pruner) ask(ctx context.Context, method, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://tsrestic"+path, nil)
	if err != nil {
		return nil, fmt.Errorf("asking the server: %w", err)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("asking the server: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()

		text, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))

		return nil, fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, bytes.TrimSpace(text))
	}

	return resp, nil
}

type arrival struct {
	Name string    `json:"name"`
	Time time.Time `json:"time"`
}

// arrivals returns when the server got each object of a type.
func (p *pruner) arrivals(ctx context.Context, typ string) ([]arrival, error) {
	resp, err := p.ask(ctx, http.MethodGet, "/-/arrivals/"+p.name+"/"+typ)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var list []arrival
	if err := json.UnmarshalRead(resp.Body, &list); err != nil {
		return nil, fmt.Errorf("reading arrivals of %s: %w", typ, err)
	}

	return list, nil
}

// waitForClients returns when there is no lock, and removes those that nobody
// refreshes. restic unlock would go by hostname and PID, which another machine
// may have too.
func (p *pruner) waitForClients(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, waitTime, ErrBusy)
	defer cancel()

	for {
		locks, err := p.arrivals(ctx, "locks")
		if err != nil {
			return err
		}

		live := 0

		for _, lock := range locks {
			if time.Since(lock.Time) <= lockAge {
				live++

				continue
			}

			p.Log.Warn("removing a dead lock", "lock", lock.Name, "arrived", lock.Time)

			resp, err := p.ask(ctx, http.MethodDelete, "/"+p.name+"/locks/"+lock.Name)
			if err != nil {
				return err
			}

			resp.Body.Close()
		}

		if live == 0 {
			return nil
		}

		p.Log.Info("waiting for clients", "locks", live)

		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for clients: %w", context.Cause(ctx))
		case <-time.After(pollInterval):
		}
	}
}

// hold keeps clients from adding until release. The context it returns ends with
// ErrHoldLost if the server does not keep to that.
func (p *pruner) hold(ctx context.Context) (held context.Context, release func(), err error) {
	// It has to outlast restic, which takes a moment to stop when ctx ends.
	request, release := context.WithCancel(context.WithoutCancel(ctx))
	giveUp := context.AfterFunc(ctx, release)

	resp, err := p.ask(request, http.MethodPost, "/-/hold/"+p.name) //nolint:bodyclose // the goroutine below does
	giveUp()

	if err != nil {
		release()

		return nil, nil, err
	}

	held, lost := context.WithCancelCause(ctx)

	go func() {
		defer resp.Body.Close()

		// Nothing comes, until the end.
		io.Copy(io.Discard, resp.Body) //nolint:errcheck // any end is one
		lost(ErrHoldLost)
	}()

	return held, release, nil
}

// checkDates compares the time that each snapshot claims with that of its
// arrival, which no client chooses.
func (p *pruner) checkDates(ctx context.Context) error {
	var out bytes.Buffer
	if err := p.restic(ctx, &out, "snapshots", "--json", "--no-lock"); err != nil {
		return err
	}

	var snapshots []struct {
		ID   string    `json:"id"`
		Time time.Time `json:"time"`
	}
	if err := json.Unmarshal(out.Bytes(), &snapshots); err != nil {
		return fmt.Errorf("reading snapshots: %w", err)
	}

	arrivals, err := p.arrivals(ctx, "snapshots")
	if err != nil {
		return err
	}

	claims := map[string]time.Time{}
	for _, s := range snapshots {
		claims[s.ID] = s.Time
	}

	doubts := []error{}

	for _, a := range arrivals {
		claim, ok := claims[a.Name]
		delete(claims, a.Name)

		if !ok {
			doubts = append(doubts, fmt.Errorf("%s: restic does not know it", a.Name))
		} else if a.Time.Sub(claim).Abs() > dateGap {
			doubts = append(doubts, fmt.Errorf("%s: says %s, arrived %s", a.Name, claim.Format(time.RFC3339), a.Time.Format(time.RFC3339)))
		}
	}

	for id := range claims {
		doubts = append(doubts, fmt.Errorf("%s: the server does not have it", id))
	}

	if len(doubts) > 0 {
		return fmt.Errorf("%w:\n%w", ErrDates, errors.Join(doubts...))
	}

	return nil
}

func (p *pruner) restic(ctx context.Context, stdout io.Writer, args ...string) error {
	p.Log.Info("starting restic", "args", args)

	cmd := exec.CommandContext(ctx, "restic", args...)
	cmd.Env = append(
		os.Environ(),
		"RESTIC_REPOSITORY=rest:http+unix://"+p.Socket+":/"+p.name+"/",
		"RESTIC_PASSWORD_FILE="+p.PasswordFile,
	)
	cmd.Stdout, cmd.Stderr = stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Not a kill at once, or its lock would stay and keep every client out.
	// Without the hold the server refuses its deletes anyway.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGINT) }
	cmd.WaitDelay = stopTime

	err := cmd.Run()
	// restic calls it a success when it may not delete a pack.
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}

	if err != nil {
		return fmt.Errorf("restic %s: %w", args[0], err)
	}

	return nil
}
