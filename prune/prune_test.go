package prune

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	_ "github.com/rclone/rclone/backend/alias"
	_ "github.com/rclone/rclone/backend/local"
	rclone "github.com/rclone/rclone/fs/config"
	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/config"
	"github.com/kradalby/tsrestic/remote"
	"github.com/kradalby/tsrestic/serve"
)

// childEnv makes the test binary a prune that TestKill can kill.
const childEnv = "PRUNE_TEST_SOCKET"

func TestMain(m *testing.M) {
	if socket := os.Getenv(childEnv); socket != "" {
		o := options(socket, os.Args[1], os.Args[2:]...)
		o.Log = slog.New(slog.NewTextHandler(os.Stderr, nil))

		if err := Run(context.Background(), o); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}

		os.Exit(0)
	}

	os.Exit(run(m))
}

// run gives rclone a configuration, which it has one of per process.
func run(m *testing.M) int {
	dir, err := os.MkdirTemp("", "prune")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	conf := filepath.Join(dir, "rclone.conf")
	password := filepath.Join(dir, "password")

	if err := errors.Join(
		os.WriteFile(conf, nil, 0o600),
		os.WriteFile(password, []byte("geheim"), 0o600),
		remote.Setup(conf, nil, slog.New(slog.DiscardHandler)),
		// For restic as a client, and for options in a child.
		os.Setenv("RESTIC_PASSWORD_FILE", password),
		os.Setenv("RESTIC_CACHE_DIR", filepath.Join(dir, "cache")),
	); err != nil {
		panic(err)
	}

	return m.Run()
}

func options(socket, repo string, keep ...string) Options {
	return Options{
		Tailnet: "n", Repo: "s/" + repo, Socket: socket,
		PasswordFile: os.Getenv("RESTIC_PASSWORD_FILE"), ReadParts: 1, Keep: keep,
	}
}

// site is a server with the store "s" in tailnet "n". Its clients work on the
// directory of a repository, which looks the same on both backends.
type site struct {
	root   string
	socket string
	// restics has a line with the PID and the arguments of each restic that a
	// prune starts.
	restics string
	// stop ends every hold.
	stop func()
	// before sees each request ahead of the server.
	before atomic.Pointer[func(*http.Request)]
	// running counts requests.
	running atomic.Int64
}

func newSite(t *testing.T, backend string) *site {
	t.Helper()

	// The path of a socket has to be short.
	dir, err := os.MkdirTemp("", "")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	s := &site{root: filepath.Join(dir, "s"), socket: filepath.Join(dir, "sock"), restics: filepath.Join(dir, "restics")}
	require.NoError(t, os.Mkdir(s.root, 0o700))

	store := &config.Store{Path: s.root}
	if backend == "rclone" {
		section := filepath.Base(dir)
		rclone.FileSetValue(section, "type", "alias")
		rclone.FileSetValue(section, "remote", s.root)

		store = &config.Store{Rclone: section + ":"}
	} else {
		require.NoError(t, os.WriteFile(filepath.Join(s.root, ".tsrestic"), nil, 0o600))
	}

	srv, err := serve.New(&config.Config{Tailnets: map[string]*config.Tailnet{
		"n": {Stores: map[string]*config.Store{"s": store}},
	}}, prometheus.NewRegistry(), slog.New(slog.NewTextHandler(t.Output(), nil)))
	require.NoError(t, err)

	stop := make(chan struct{})
	s.stop = sync.OnceFunc(func() { close(stop) })
	s.watch(func(*http.Request) {})

	local := srv.Local(stop)
	//nolint:gosec // no stranger can reach it
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.running.Add(1)
		defer s.running.Add(-1)

		(*s.before.Load())(r)
		local.ServeHTTP(w, r)
	})}

	ln, err := net.Listen("unix", s.socket)
	require.NoError(t, err)

	go server.Serve(ln)

	t.Cleanup(func() { server.Close() })

	restic, err := exec.LookPath("restic")
	require.NoError(t, err)
	fakes(t, "restic", fmt.Sprintf("echo \"$$ $*\" >>'%s'\nexec '%s' \"$@\"", s.restics, restic))

	return s
}

// fakes puts a script ahead of the program with that name.
func fakes(t *testing.T, name, script string) {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func (s *site) watch(f func(*http.Request)) { s.before.Store(&f) }

func (s *site) dir(repo string) string { return filepath.Join(s.root, repo) }

// started returns the arguments of each restic since the last call.
func (s *site) started(t *testing.T) []string {
	t.Helper()

	log, err := os.ReadFile(s.restics)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	require.NoError(t, err)
	require.NoError(t, os.Remove(s.restics))

	var started []string

	for line := range strings.Lines(string(log)) {
		_, args, _ := strings.Cut(strings.TrimSpace(line), " ")
		started = append(started, args)
	}

	return started
}

// restic is a client. It does not count as started.
func (s *site) restic(t *testing.T, repo string, args ...string) (string, error) {
	t.Helper()

	log, _ := os.ReadFile(s.restics)
	defer os.WriteFile(s.restics, log, 0o600)

	cmd := exec.CommandContext(t.Context(), "restic", append([]string{"-q", "-r", s.dir(repo)}, args...)...)
	out, err := cmd.CombinedOutput()
	t.Logf("restic %v: %v\n%s", args, err, out)

	return string(out), err
}

func (s *site) must(t *testing.T, repo string, args ...string) string {
	t.Helper()

	out, err := s.restic(t, repo, args...)
	require.NoError(t, err)

	return out
}

func (s *site) snapshots(t *testing.T, repo string) []string {
	t.Helper()

	var list []struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal([]byte(s.must(t, repo, "snapshots", "--no-lock", "--json")), &list))

	ids := []string{}
	for _, sn := range list {
		ids = append(ids, sn.ID)
	}

	return ids
}

// A new repository with the password "geheim". One from restic init takes half a
// second to open, and these tests do that hundreds of times.
const (
	emptyConfig = "OVSln0PNaI9chOWv2ZU1kYPvyfZWpjzbMRNBIdOF1ubp9oSVh9YUeX31uth8X06//GNwgInRomOksjgP8Sll7vvqDdN8O4c2Z3ubGe9oHAV+OLlG900e7MpzKke6UUiX2aLCPJHV+nI2p2QP8pJSKWaIM2FcwJ4yzqq3O6cJWZcE+rA8AGmp0ZsPxD4d+fb53R0t0VHPe4eTbTI="
	emptyKey    = `{"created":"2000-01-01T00:00:00Z","username":"test","hostname":"test","kdf":"scrypt","N":128,"r":1,"p":1,"salt":"f8gSX0WI1LuH3rX1N2X6bmW6jj64EKuDQ5XNjoMl0B5WiLw3MNM/G0pcJ0a4k0kivHqmg3y+Z8HvHx0Fodt2XQ==","data":"cBsCW84ldDHyQvKEkwKTJkRe4j0CdUjfpim52Ee5RBXRmwaECQPTHM+UyD/9nyk4+XekiBW5WUKmEklHrbFdChPLZk7F77PbnQJSg93IncI62o22DyscoFRF4iTyI47vZfQ4+uCQtzktN8sutbMvr3SmzBvKgIAhbEfMP53Xj3wzgUOjp0FSgZJKLYFEoprIX6PKy0yYIqxYKw+bSuC1uw=="}`
)

func (s *site) init(t *testing.T, repo string) {
	t.Helper()

	for _, dir := range []string{"data", "index", "keys", "locks", "snapshots"} {
		require.NoError(t, os.MkdirAll(filepath.Join(s.dir(repo), dir), 0o700))
	}

	conf, err := base64.StdEncoding.DecodeString(emptyConfig)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(s.dir(repo), "config"), conf, 0o600))

	id := sha256.Sum256([]byte(emptyKey))
	require.NoError(t, os.WriteFile(filepath.Join(s.dir(repo), "keys", hex.EncodeToString(id[:])), []byte(emptyKey), 0o600))
}

// fill makes a repository with a backup at each age. All have a part in common
// with those after them, so a prune has to repack.
func (s *site) fill(t *testing.T, repo string, ages ...time.Duration) (src string) {
	t.Helper()

	src = t.TempDir()

	s.init(t, repo)

	for i, age := range ages {
		for _, name := range []string{"changes", fmt.Sprintf("stays%d", i)} {
			content := make([]byte, 100_000)
			rand.Read(content)
			require.NoError(t, os.WriteFile(filepath.Join(src, name), content, 0o600))
		}

		s.must(t, repo, "backup", "--time", time.Now().Add(-age).Format(time.DateTime), src)
	}

	return src
}

// fiveAges with keepTwo leave the last two.
var fiveAges = []time.Duration{40 * time.Hour, 30 * time.Hour, 20 * time.Hour, 10 * time.Hour, 0}

const keepTwo = "--keep-within=15h"

// tree returns each file of "mine" but its locks, with its content and
// time.
func (s *site) tree(t *testing.T) map[string]string {
	t.Helper()

	files := map[string]string{}

	require.NoError(t, filepath.WalkDir(s.dir("mine"), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			if d != nil && d.Name() == "locks" {
				return fs.SkipDir
			}

			return err
		}

		st, err := d.Info()
		require.NoError(t, err)
		content, err := os.ReadFile(path)
		require.NoError(t, err)

		files[strings.TrimPrefix(path, s.dir("mine")+"/")] = fmt.Sprintf("%s %x", st.ModTime(), sha256.Sum256(content))

		return nil
	}))

	return files
}

// backups are the files of tree that cannot be built again.
func (s *site) backups(t *testing.T) map[string]string {
	t.Helper()

	files := s.tree(t)
	maps.DeleteFunc(files, func(name, _ string) bool { return strings.HasPrefix(name, "index/") })

	return files
}

func (s *site) locks(t *testing.T, repo string) []string {
	t.Helper()

	locks, err := filepath.Glob(filepath.Join(s.dir(repo), "locks", "*"))
	require.NoError(t, err)

	// restic on a directory first writes to another name.
	return slices.DeleteFunc(locks, func(name string) bool { return strings.Contains(name, "-tmp-") })
}

func (s *site) prune(t *testing.T, change func(*Options), keep ...string) error {
	t.Helper()

	o := options(s.socket, "mine", keep...)
	o.Log = slog.New(slog.NewTextHandler(t.Output(), nil))

	if change != nil {
		change(&o)
	}

	return Run(t.Context(), o)
}

func isHold(r *http.Request) bool { return strings.HasPrefix(r.URL.Path, "/-/hold/") }

func TestPrune(t *testing.T) {
	for _, backend := range []string{"disk", "rclone"} {
		t.Run(backend, func(t *testing.T) {
			s := newSite(t, backend)
			src := s.fill(t, "mine", fiveAges...)
			all, before := s.snapshots(t, "mine"), s.backups(t)

			require.NoError(t, s.prune(t, nil, keepTwo, "--keep-hourly=1"))
			require.Equal(t, []string{
				"snapshots --json --no-lock",
				"repair index --read-all-packs --retry-lock=30m",
				"check --read-data --retry-lock=30m",
				"forget --retry-lock=30m " + keepTwo + " --keep-hourly=1",
				"prune --retry-lock=30m",
			}, s.started(t))

			require.ElementsMatch(t, all[3:], s.snapshots(t, "mine"))
			s.must(t, "mine", "check", "--read-data")

			after := s.backups(t)
			gone := 0

			for name := range before {
				if _, ok := after[name]; !ok && strings.HasPrefix(name, "data/") {
					gone++
				}
			}

			require.Positive(t, gone)

			// It let go of the repository.
			s.must(t, "mine", "backup", src)
			require.NoError(t, s.prune(t, nil, keepTwo))
			require.Empty(t, s.locks(t, "mine"))
		})
	}
}

// TestLeftovers: a run that was killed after it forgot leaves packs that the
// next one removes, though that has nothing to forget.
func TestLeftovers(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	s.must(t, "mine", "forget", keepTwo)

	keep, before := s.snapshots(t, "mine"), s.backups(t)

	require.NoError(t, s.prune(t, nil, keepTwo))
	require.ElementsMatch(t, keep, s.snapshots(t, "mine"))
	require.Less(t, len(s.backups(t)), len(before))
	s.must(t, "mine", "check", "--read-data")
}

func TestUndo(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "mine", fiveAges...)

	for _, tt := range []struct {
		name string
		zfs  string
		ok   bool
		want string
	}{
		{"none", "", false, "has no snapshot"},
		{"no dataset", "exit 1", false, "exit status 1"},
		{"a list that breaks", ago(time.Hour) + "; exit 1", false, "exit status 1"},
		{"not a time", "echo -", false, "parsing"},
		{"too old", ago(26 * time.Hour), false, "26h0m0s old"},
		{"in the future", ago(-time.Hour), false, "-1h0m0s old"},
		{"recent", ago(24*time.Hour) + "; " + ago(26*time.Hour), true, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fakes(t, "zfs", `case "$*" in
"list -H -o name /undo/mine") echo tank/undo ;;
"list -Hp -t snapshot -d 1 -o creation -S creation tank/undo") `+tt.zfs+`
: ;;
*) exit 1 ;;
esac`)

			before := s.tree(t)
			err := s.prune(t, func(o *Options) { o.UndoPath = "/undo/mine" }, keepTwo)

			if tt.ok {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, ErrNoUndo)
			require.ErrorContains(t, err, tt.want)
			require.Empty(t, s.started(t))
			require.Equal(t, before, s.tree(t))
		})
	}

	t.Run("no zfs", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		require.ErrorIs(t, s.prune(t, func(o *Options) { o.UndoPath = "/undo/mine" }, keepTwo), ErrNoUndo)
	})
}

func ago(d time.Duration) string { return fmt.Sprintf("echo %d", time.Now().Add(-d).Unix()) }

func TestDates(t *testing.T) {
	junk := func(name string) func(*testing.T, *site) string {
		return func(t *testing.T, s *site) string {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(s.dir("mine"), "snapshots", name), []byte("junk"), 0o600))

			return name
		}
	}
	made := func(age time.Duration) func(*testing.T, *site) string {
		return func(t *testing.T, s *site) string {
			t.Helper()
			s.must(t, "mine", "backup", "--time", time.Now().Add(-age).Format(time.DateTime), t.TempDir())

			return ""
		}
	}

	for _, tt := range []struct {
		name string
		add  func(*testing.T, *site) string
		want error
	}{
		{"47 h back", made(47 * time.Hour), nil},
		{"49 h back", made(49 * time.Hour), ErrDates},
		{"49 h ahead", made(-49 * time.Hour), ErrDates},
		{"a name that restic ignores", junk("junk"), ErrDates},
		{"junk", junk(hex.EncodeToString(make([]byte, 32))), new(exec.ExitError)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSite(t, "disk")
			s.fill(t, "mine", 30*time.Hour, 0)

			known := s.snapshots(t, "mine")
			name := tt.add(t, s)
			before := s.tree(t)
			err := s.prune(t, nil, "--keep-within=1h")

			if tt.want == nil {
				require.NoError(t, err)

				return
			}

			if tt.want == ErrDates { //nolint:errorlint // which case it is
				require.ErrorIs(t, err, ErrDates)

				if name == "" {
					name = slices.DeleteFunc(s.snapshots(t, "mine"), func(id string) bool { return slices.Contains(known, id) })[0]
				}

				require.ErrorContains(t, err, name)

				for _, id := range known {
					require.NotContains(t, err.Error(), id)
				}
			} else {
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit)
			}

			require.Len(t, s.started(t), 1)
			require.Equal(t, before, s.tree(t))
		})
	}
}

// TestSnapshotGone: somebody else deletes in the repository.
func TestSnapshotGone(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "mine", 30*time.Hour, 0)

	gone := s.snapshots(t, "mine")[0]

	s.watch(func(r *http.Request) {
		if r.URL.Path == "/-/arrivals/n/s/mine/snapshots" {
			os.Remove(filepath.Join(s.dir("mine"), "snapshots", gone))
		}
	})

	err := s.prune(t, nil, keepTwo)
	require.ErrorIs(t, err, ErrDates)
	require.ErrorContains(t, err, gone)
	require.Len(t, s.started(t), 1)
}

func TestReadParts(t *testing.T) {
	require.Equal(t, "--read-data", readData(1, time.Now()))

	asked := map[string]bool{}
	for week := range 3 {
		asked[readData(3, time.Now().AddDate(0, 0, 7*week))] = true
	}

	require.Equal(t, map[string]bool{
		"--read-data-subset=1/3": true, "--read-data-subset=2/3": true, "--read-data-subset=3/3": true,
	}, asked)

	s := newSite(t, "disk")
	s.fill(t, "mine", 0)
	require.NoError(t, s.prune(t, func(o *Options) { o.ReadParts = 3 }, keepTwo))
	require.Contains(t, s.started(t)[2], "--read-data-subset=")
}

// TestOptions: nothing runs with options that are not right.
func TestOptions(t *testing.T) {
	for _, rule := range []string{
		"--keep-hourly=24", "--keep-daily=7", "--keep-weekly=5", "--keep-monthly=12", "--keep-yearly=75",
		"--keep-within=14d", "--keep-within=1y5m7d2h", "--keep-within-hourly=2d", "--keep-within-daily=7d",
		"--keep-within-weekly=1m", "--keep-within-monthly=1y", "--keep-within-yearly=75y",
	} {
		require.NoError(t, options("", "mine", rule).check(), rule)
	}

	s := newSite(t, "disk")
	s.watch(func(r *http.Request) { t.Errorf("asked for %s", r.URL) })

	for _, keep := range [][]string{
		{},
		{""},
		{"--keep-last=3"},
		{"--keep-tag=x"},
		{"--keep-id=x"},
		{"--keep-within", "14d"},
		{"--keep-daily", "7"},
		{"--keep-daily=-1"},
		{"--keep-daily=unlimited"},
		{"--keep-daily="},
		{"--keep-within=14"},
		{"--keep-within="},
		{"--keep-within-last=3d"},
		{"--keep-daily=7\n"},
		{"--keep-daily=7 --keep-last=3"},
		{"--prune"},
		{"--unsafe-allow-remove-all"},
		{"0123abcd"},
		{"--keep-daily=7", "--keep-last=3"},
		{"--keep-daily=7", "0123abcd"},
	} {
		require.ErrorIs(t, s.prune(t, nil, keep...), ErrInvalid, keep)
	}

	for _, change := range []func(*Options){
		func(o *Options) { o.Tailnet = "" },
		func(o *Options) { o.Tailnet = "-" },
		func(o *Options) { o.Repo = "" },
		func(o *Options) { o.Repo = "mine" },
		func(o *Options) { o.Repo = "s/" },
		func(o *Options) { o.Repo = "s/mine/data" },
		func(o *Options) { o.Repo = "s/.." },
		func(o *Options) { o.PasswordFile = "" },
		func(o *Options) { o.ReadParts = 0 },
	} {
		require.ErrorIs(t, s.prune(t, change, keepTwo), ErrInvalid)
	}

	require.Empty(t, s.started(t))
}

// SetPollForTesting makes the wait for clients short.
func SetPollForTesting(t *testing.T, interval, atMost time.Duration) {
	t.Helper()

	pollBefore, waitBefore := pollInterval, waitTime
	pollInterval, waitTime = interval, atMost

	t.Cleanup(func() { pollInterval, waitTime = pollBefore, waitBefore })
}

// leaveLock kills a backup, whose lock then has the name of this machine and the PID
// of nobody. restic unlock would take it for dead at once.
func (s *site) leaveLock(t *testing.T) string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "restic", "-r", s.dir("mine"), "backup", "--stdin")
	in, err := cmd.StdinPipe()
	require.NoError(t, err)

	defer in.Close()

	require.NoError(t, cmd.Start())
	require.Eventually(t, func() bool { return len(s.locks(t, "mine")) > 0 }, time.Minute, 10*time.Millisecond)
	require.NoError(t, cmd.Process.Kill())
	require.Error(t, cmd.Wait())

	s.started(t)

	return s.locks(t, "mine")[0]
}

func TestWaitsForClient(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "mine", fiveAges...)
	lock := s.leaveLock(t)
	age := func(d time.Duration) {
		at := time.Now().Add(-d)
		require.NoError(t, os.Chtimes(lock, at, at))
	}

	var holds atomic.Int64

	looks := make(chan struct{}, 1000)

	s.watch(func(r *http.Request) {
		switch {
		case isHold(r):
			holds.Add(1)
		case r.URL.Path == "/-/arrivals/n/s/mine/locks":
			looks <- struct{}{}
		}
	})

	before := s.tree(t)

	SetPollForTesting(t, 10*time.Millisecond, 100*time.Millisecond)
	age(34 * time.Minute)
	require.ErrorIs(t, s.prune(t, nil, keepTwo), ErrBusy)
	require.FileExists(t, lock)
	require.Zero(t, holds.Load())
	require.Empty(t, s.started(t))
	require.Equal(t, before, s.tree(t))

	SetPollForTesting(t, 10*time.Millisecond, time.Minute)

	done := make(chan error, 1)

	go func() { done <- s.prune(t, nil, keepTwo) }()

	for len(looks) > 0 {
		<-looks
	}

	for range 5 {
		<-looks
	}

	require.Zero(t, holds.Load())
	require.FileExists(t, lock)
	age(36 * time.Minute)
	require.NoError(t, <-done)
	require.EqualValues(t, 1, holds.Load())
	require.NoFileExists(t, lock)
}

// TestHoldRefused: another prune is at work, or there is no such repository.
func TestHoldRefused(t *testing.T) {
	for _, backend := range []string{"disk", "rclone"} {
		t.Run(backend, func(t *testing.T) {
			s := newSite(t, backend)
			s.fill(t, "mine", fiveAges...)

			before := s.tree(t)
			o := options(s.socket, "mine", keepTwo)
			reached, proceed := make(chan struct{}), make(chan struct{})

			var asked atomic.Int64

			s.watch(func(r *http.Request) {
				if r.URL.Path == "/-/arrivals/n/s/mine/snapshots" && asked.Add(1) == 1 {
					close(reached)
					<-proceed
				}
			})

			o.Log = slog.New(slog.DiscardHandler)
			first := make(chan error, 1)

			go func() { first <- Run(t.Context(), o) }()

			<-reached
			s.started(t)
			require.ErrorContains(t, s.prune(t, nil, keepTwo), "409")
			require.ErrorContains(t, s.prune(t, func(o *Options) { o.Repo = "s/missing" }, keepTwo), "404")
			require.Empty(t, s.started(t))
			require.Equal(t, before, s.tree(t))
			close(proceed)
			require.NoError(t, <-first)
		})
	}
}

// askHold asks for the hold, gives it back, and returns the status.
func (s *site) askHold(t *testing.T) int {
	t.Helper()

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", s.socket)
	}}}

	resp, err := client.Post("http://x/-/hold/n/s/mine", "", nil)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()

	return resp.StatusCode
}

func (s *site) awaitRelease(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return s.askHold(t) == 200 }, 20*time.Second, 10*time.Millisecond)
}

// TestHoldLost: clients may add again, so what restic still does comes from an
// old view.
func TestHoldLost(t *testing.T) {
	for _, tt := range []struct {
		name  string
		match func(*http.Request, string) bool
		steps int
	}{
		{"check", func(r *http.Request, step string) bool {
			return step == "check" && strings.HasPrefix(r.URL.Path, "/n/s/mine/data/")
		}, 3},
		{"forget", func(r *http.Request, _ string) bool {
			return r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/n/s/mine/snapshots/")
		}, 4},
		{"between forget and prune", func(r *http.Request, step string) bool {
			// The last that restic does is to remove its lock.
			return step == "forget" && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/n/s/mine/locks/")
		}, 4},
		{"prune", func(r *http.Request, step string) bool {
			return step == "prune" && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/n/s/mine/data/")
		}, 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSite(t, "disk")
			s.fill(t, "mine", fiveAges...)

			lost := make(chan map[string]string, 1)
			// Nothing that matches gets on before clients can add.
			lose := sync.OnceFunc(func() {
				lost <- s.backups(t)

				s.stop()
				s.awaitRelease(t)
			})

			s.watch(func(r *http.Request) {
				if tt.match(r, s.step()) {
					lose()
				}
			})

			require.ErrorIs(t, s.prune(t, nil, keepTwo), ErrHoldLost)

			before := <-lost

			require.Eventually(t, func() bool { return s.running.Load() == 0 }, 20*time.Second, 10*time.Millisecond)
			require.Equal(t, before, s.backups(t))
			require.Len(t, s.started(t), tt.steps)
			require.Empty(t, s.locks(t, "mine"))
		})
	}
}

// step returns the command of the restic that a prune started last.
func (s *site) step() string {
	_, step := s.last()

	return step
}

// last returns the PID and the command of the restic that a prune started last.
func (s *site) last() (pid int, command string) {
	log, _ := os.ReadFile(s.restics)
	lines := strings.Split(strings.TrimSpace(string(log)), "\n")

	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 2 {
		return 0, ""
	}

	pid, _ = strconv.Atoi(fields[0])

	return pid, fields[1]
}

// TestStopped: whoever stops a prune finds no lock of it, and the hold lasts
// until restic is gone.
func TestStopped(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "mine", fiveAges...)

	before := s.backups(t)
	ctx, cancel := context.WithCancel(t.Context())
	held := make(chan int, 1)

	s.watch(func(r *http.Request) {
		switch {
		case s.step() == "check" && strings.HasPrefix(r.URL.Path, "/n/s/mine/data/"):
			cancel()
		case ctx.Err() != nil && r.Method == http.MethodDelete:
			// The last that restic does is to remove its lock.
			held <- s.askHold(t)
		}
	})

	o := options(s.socket, "mine", keepTwo)
	o.Log = slog.New(slog.NewTextHandler(t.Output(), nil))

	require.ErrorIs(t, Run(ctx, o), context.Canceled)
	require.Equal(t, 409, <-held)
	require.Empty(t, s.locks(t, "mine"))
	require.Equal(t, before, s.backups(t))
	require.Len(t, s.started(t), 3)
	s.awaitRelease(t)
}

// TestKill kills a prune with all it started ahead of each write to the
// repository. What a rule keeps is whole at once, and the next run goes through.
func TestKill(t *testing.T) {
	s := newSite(t, "disk")
	s.fill(t, "start", fiveAges...)

	keep := s.snapshots(t, "start")[3:]

	exe, err := os.Executable()
	require.NoError(t, err)

	// kill returns the number of writes that the prune got to, and whether it
	// was killed at the nth.
	kill := func(t *testing.T, repo string, n int64) (int64, bool) {
		t.Helper()
		require.NoError(t, os.CopyFS(s.dir(repo), os.DirFS(s.dir("start"))))

		var (
			writes atomic.Int64
			out    bytes.Buffer
		)

		cmd := exec.CommandContext(t.Context(), exe, repo, keepTwo)
		cmd.Env = append(os.Environ(), childEnv+"="+s.socket)
		cmd.Stdout, cmd.Stderr = &out, &out
		started := make(chan *os.Process, 1)

		s.watch(func(r *http.Request) {
			if isHold(r) || r.Method != http.MethodPost && r.Method != http.MethodDelete {
				return
			}

			switch i := writes.Add(1); {
			case i == n:
				pid, _ := s.last()
				(<-started).Kill()
				syscall.Kill(pid, syscall.SIGKILL)

				fallthrough
			case n > 0 && i > n:
				// Sent, but it never got here.
				panic(http.ErrAbortHandler)
			}
		})
		defer s.watch(func(*http.Request) {})

		require.NoError(t, cmd.Start())

		started <- cmd.Process

		err := cmd.Wait()
		t.Logf("%v\n%s", err, out.String())

		if err != nil {
			require.Equal(t, syscall.SIGKILL, cmd.ProcessState.Sys().(syscall.WaitStatus).Signal())
		}

		return writes.Load(), err != nil
	}

	writes, killed := kill(t, "whole", 0)
	require.False(t, killed)
	require.ElementsMatch(t, keep, s.snapshots(t, "whole"))

	at := []int64{writes / 2, writes - 4, writes - 1}
	if !testing.Short() {
		at = nil
		for n := range writes {
			at = append(at, n+1)
		}
	}

	for _, n := range at {
		repo := fmt.Sprintf("killed%d", n)

		t.Run(repo, func(t *testing.T) {
			if _, killed := kill(t, repo, n); !killed {
				// How restic packs is up to chance.
				require.Greater(t, n, writes-3)
				t.Skip("it was done before")
			}

			require.Subset(t, s.snapshots(t, repo), keep)
			s.must(t, repo, "check", "--read-data", "--no-lock")

			for _, lock := range s.locks(t, repo) {
				at := time.Now().Add(-36 * time.Minute)
				require.NoError(t, os.Chtimes(lock, at, at))
			}

			require.NoError(t, s.prune(t, func(o *Options) { o.Repo = "s/" + repo }, keepTwo))
			require.ElementsMatch(t, keep, s.snapshots(t, repo))
			s.must(t, repo, "check", "--read-data")
		})
	}
}

// TestForgedIndex: a client adds packs, and an index that says they hold what the
// good ones do. bench/forged_index.sh builds what makes them.
func TestForgedIndex(t *testing.T) {
	bin := os.Getenv("FORGE_BIN")
	if bin == "" {
		t.Skip("no FORGE_BIN")
	}

	for _, kind := range []string{"junk", "header", "valid"} {
		t.Run(kind, func(t *testing.T) {
			s := newSite(t, "disk")
			src := s.fill(t, "mine", fiveAges...)
			before := s.backups(t)

			for _, step := range []string{"packs", "index"} {
				cmd := exec.CommandContext(t.Context(), bin, "-test.run=^TestForge$")
				cmd.Env = append(
					os.Environ(), "RESTIC_PASSWORD=geheim", "FORGE_REPO="+s.dir("mine"),
					"FORGE_LIST="+filepath.Join(filepath.Dir(s.root), "forged"), "FORGE_KIND="+kind, "FORGE_STEP="+step,
				)
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, string(out))
			}

			forged := s.backups(t)
			require.Greater(t, len(forged), len(before))

			err := s.prune(t, nil, keepTwo)
			if kind == "header" {
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit)
				require.ErrorContains(t, err, "restic check")
				require.Equal(t, forged, s.backups(t))
			} else {
				require.NoError(t, err)
				require.Len(t, s.snapshots(t, "mine"), 2)
			}

			out := t.TempDir()
			s.must(t, "mine", "restore", "latest", "--target", out)

			want, err := os.ReadDir(src)
			require.NoError(t, err)
			require.Len(t, want, 1+len(fiveAges))

			for _, f := range want {
				content, err := os.ReadFile(filepath.Join(src, f.Name()))
				require.NoError(t, err)

				got, err := os.ReadFile(filepath.Join(out, src, f.Name()))
				require.NoError(t, err)
				require.True(t, bytes.Equal(content, got), f.Name())
			}
		})
	}
}
