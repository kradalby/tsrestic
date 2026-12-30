package serve

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/prune"
	"github.com/kradalby/tsrestic/remote"
)

// packs returns the names of the packs in mine.
func (s *pruneSite) packs(t *testing.T) []string {
	t.Helper()

	var packs []string

	for name := range s.mine(t) {
		if strings.HasPrefix(name, "data/") {
			packs = append(packs, name)
		}
	}

	return packs
}

// lists says whether a client gets a list.
func (s *site) lists(t *testing.T, typ string) bool {
	t.Helper()

	return s.raw(t, "GET /s/mine/"+typ+"/ HTTP/1.1\r\nHost: x\r\nAccept: "+listV2+"\r\n\r\n") == 200
}

// shows says whether a client gets a list that has an object.
func (s *site) shows(t *testing.T, typ, name string) bool {
	t.Helper()

	code, list := s.do(t, http.MethodGet, "/s/mine/"+typ+"/", "")
	require.Equal(t, 200, code)

	return strings.Contains(list, name)
}

// TestWrongList: restic deletes by what a list lacks, and a cloud may answer
// wrong for a moment.
func TestWrongList(t *testing.T) {
	start := newPruneSite(t, "disk")
	start.fill(t, "mine", fiveAges...)

	for _, tt := range []struct {
		step, typ string
		all       bool
		want      error
		steps     int
	}{
		{"", "snapshots", true, errNoSnapshots, 0},
		{"snapshots", "snapshots", false, errChanged, 2},
		{"repair", "data", true, errChanged, 3},
		{"repair", "index", false, errChanged, 3},
		{"check", "data", false, errChanged, 4},
		{"forget", "snapshots", false, errChanged, 5},
		{"prune", "snapshots", true, errChanged, 6},
		{"prune", "snapshots", false, errChanged, 6},
		{"prune", "index", false, errChanged, 6},
		{"prune", "data", false, errChanged, 6},
	} {
		name := tt.step + " " + tt.typ
		if tt.all {
			name += ", all"
		}

		t.Run(name, func(t *testing.T) {
			if testing.Short() && !tt.all {
				t.Skip("the others do the same with one name")
			}

			s := start.copy(t, "disk")

			keep, packs, before, index := s.snapshots(t)[3:], s.packs(t), s.backups(t), s.mine(t)
			hidden := ""

			s.hide(func(typ, name string) bool {
				if typ != tt.typ || s.step() != tt.step {
					return false
				}

				if hidden == "" && (typ != "snapshots" || name == keep[0]) {
					hidden = name
				}

				return tt.all || name == hidden
			})

			out, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, out, tt.want.Error())
			require.Len(t, s.started(t), tt.steps)
			require.Subset(t, s.packs(t), packs)
			require.Subset(t, s.snapshots(t), keep)
			s.must(t, "mine", "check", "--read-data")

			if tt.step != "prune" {
				require.Equal(t, before, s.backups(t))
			}

			if tt.steps < 4 {
				require.Equal(t, index, s.mine(t), "the index too")
			}
		})
	}
}

// TestUnexpected: a name that nobody stored is as wrong as one that is missing.
func TestUnexpected(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)

	before := s.mine(t)

	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
			if typ == "index" && s.step() == "repair" {
				if err := visit(id("x"), 1, time.Now()); err != nil {
					return err
				}
			}

			return next.Each(ctx, typ, visit)
		}}
	})

	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, "a list of index lacks 0 and has 1 others")
	require.Equal(t, before, s.mine(t))
}

// TestWrongDelete: the storage calls something deleted that stays, or has lost it
// before. An index that stays would send later backups to packs that are gone.
func TestWrongDelete(t *testing.T) {
	start := newPruneSite(t, "disk")
	start.fill(t, "mine", fiveAges...)

	for _, tt := range []struct {
		name, step, typ string
		lost            bool
	}{
		{"old index stays", "prune", "index", false},
		{"old index is lost", "prune", "index", true},
		{"snapshot stays", "forget", "snapshots", false},
		{"snapshot is lost", "forget", "snapshots", true},
		{"pack stays", "prune", "data", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := start.copy(t, "disk")

			packs := s.packs(t)
			// restic deletes this one ahead of the old indexes, as no index has it.
			require.Equal(t, 200, s.add(t, "data", "no pack"))

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/"+tt.typ+"/") && s.step() == tt.step {
					if !tt.lost {
						return nil
					}

					os.Remove(filepath.Join(s.dir("mine"), r.URL.Path))
				}

				return next.Serve(w, r)
			})

			out, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, out, errChanged.Error())
			require.NotContains(t, out, errDeletes.Error(), "the server itself refused them")
			require.Subset(t, s.packs(t), packs)

			if tt.typ == "index" {
				require.NoFileExists(t, s.file("data", id("no pack")))
			}
		})
	}
}

func TestKeyOf(t *testing.T) {
	names := []string{"", "junk", "abcd", id("a")[:62], id("a") + "00"}
	require.False(t, slices.ContainsFunc(names, func(name string) bool {
		_, ok := keyOf(name)

		return ok
	}))

	_, ok := keyOf(id("a"))
	require.True(t, ok)
}

// TestListFails: restic takes a 404 for an empty list, and then deletes all data.
func TestListFails(t *testing.T) {
	start := newPruneSite(t, "disk")
	start.fill(t, "mine", 0)

	for _, step := range []string{"repair data", "prune snapshots"} {
		t.Run(step, func(t *testing.T) {
			s := start.copy(t, "disk")
			before := s.mine(t)
			at, typ, _ := strings.Cut(step, " ")

			s.wrap(func(next storage) storage {
				return lists{next, func(ctx context.Context, listed string, visit remote.Visit, next storage) error {
					if s.step() != at || listed != typ {
						return next.Each(ctx, listed, visit)
					}

					// For a moment the disk has no such directory.
					dir := s.dir("mine")
					if err := os.Rename(dir, dir+".away"); err != nil {
						return err
					}
					defer os.Rename(dir+".away", dir)

					return next.Each(ctx, listed, visit)
				}}
			})

			out, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, out, errChanged.Error()+": no such repository")
			require.Empty(t, s.locks(t))

			if at == "repair" {
				require.Equal(t, before, s.mine(t))
			}

			s.must(t, "mine", "check", "--read-data")
		})
	}
}

// TestHiddenFromTheStart: the server knows what clients stored, and a list of the
// cloud that lacks it is wrong, the first one too.
func TestHiddenFromTheStart(t *testing.T) {
	start := newPruneSite(t, "disk")
	src := start.fill(t, "mine", fiveAges...)

	for _, typ := range []string{"snapshots", "index"} {
		t.Run(typ, func(t *testing.T) {
			s := start.copy(t, "rclone")

			var last string

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/"+typ+"/") {
					last = filepath.Base(r.URL.Path)
				}

				return next.Serve(w, r)
			})
			addFile(t, src)
			require.NoError(t, ends(t, s.backup(t.Context(), t, s.url, src)))
			require.NotEmpty(t, last)

			before := s.mine(t)

			s.hide(func(listed, name string) bool { return listed == typ && name == last })

			out, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, out, "a list of "+typ+" lacks 1 and has 0 others")
			require.Contains(t, out, "restart the server")
			require.Empty(t, s.started(t))
			require.Equal(t, before, s.mine(t))

			// A restart forgets, and then learns from any list.
			w := s.store.writesTo("mine")
			w.known = noFacts()
			require.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/"+typ+"/", "")))
			require.Positive(t, w.count(typ, seen))
		})
	}
}

// TestOldNames: an index that a prune deleted is in a list again, or the server only
// takes it for deleted. No backup builds on it, whatever the client still has, and
// each one is good.
func TestOldNames(t *testing.T) {
	start := newPruneSite(t, "disk")
	src := start.fill(t, "mine", fiveAges...)
	first := start.snapshots(t)[0]

	// The prune deletes this content, and then the client has it again.
	restored := t.TempDir()
	start.must(t, "mine", "restore", first, "--target", restored)

	content, err := os.ReadFile(filepath.Join(restored, src, "changes"))
	require.NoError(t, err)
	st, err := os.Stat(filepath.Join(restored, src, "changes"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(src, "changes"), content, 0o600))
	require.NoError(t, os.Chtimes(filepath.Join(src, "changes"), st.ModTime(), st.ModTime()))

	for _, way := range []string{"late", "stale", "parent", "not deleted"} {
		for _, cached := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s cached %t", way, cached), func(t *testing.T) {
				s := start.copy(t, "rclone")
				repo, cache := "rest:"+s.url+"/s/mine/", t.TempDir()

				if cached {
					_, err := runRestic(t, repo, "--cache-dir="+cache, "stats", "--mode=raw-data")
					require.NoError(t, err)
				}

				names, err := filepath.Glob(s.file("index", "*"))
				require.NoError(t, err)

				old := map[string][]byte{}

				for _, name := range names {
					old[name], err = os.ReadFile(name)
					require.NoError(t, err)
				}

				snapshot, err := os.ReadFile(s.file("snapshots", first))
				require.NoError(t, err)

				var (
					stale atomic.Int64 // lists
					lost  atomic.Bool
				)

				s.wrap(func(next storage) storage {
					return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
						switch {
						case typ != "index":
						case lost.Load():
							return nil
						case stale.Add(-1) >= 0:
							for _, name := range names {
								if err := visit(filepath.Base(name), 1, time.Now()); err != nil {
									return err
								}
							}

							return nil
						}

						return next.Each(ctx, typ, visit)
					}}
				})
				s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
					if lost.Load() && r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/index/") {
						w.WriteHeader(http.StatusNotFound)

						return nil
					}

					return next.Serve(w, r)
				})

				args := []string{"--cache-dir=" + cache, "backup", src, "--ignore-ctime", "--ignore-inode"}

				switch way {
				case "not deleted":
					for _, name := range names {
						s.store.writesTo("mine").note("index", filepath.Base(name), seen, true)
					}

					lost.Store(true)

					_, err := s.prune(t)
					require.ErrorIs(t, err, prune.ErrFailed)
					lost.Store(false)
				default:
					_, err := s.prune(t)
					require.NoError(t, err)

					for name, content := range old {
						require.NoFileExists(t, name)

						if way != "stale" {
							require.NoError(t, os.WriteFile(name, content, 0o600))
						}
					}
				}

				gone := s.file("snapshots", first)
				if way == "parent" {
					require.NoError(t, os.WriteFile(gone, snapshot, 0o600))
					require.False(t, s.shows(t, "snapshots", first))

					args = append(args, "--parent", first)
				}

				for _, name := range names {
					require.False(t, s.shows(t, "index", filepath.Base(name)))
				}

				if way == "stale" {
					stale.Store(1)
					require.False(t, s.lists(t, "index"), "it would send all data again")
					stale.Store(1)
				}

				before := len(s.snapshots(t))
				out, err := runRestic(t, repo, args...)
				require.Len(t, s.snapshots(t), before+1)
				require.Negative(t, stale.Load())

				if way == "late" || way == "stale" {
					require.NoError(t, err)
				} else { // with the parent it cannot read, but the snapshot is whole
					require.Contains(t, out, "is not known")
				}

				if way == "parent" {
					require.NoError(t, os.Remove(gone))
				}

				_, err = s.prune(t)
				require.NoError(t, err)
				s.isWhole(t, src)
			})
		}
	}
}

// TestUnread: repair leaves a pack that it cannot read out of the index, and
// deletes the old one that has it.
func TestUnread(t *testing.T) {
	s := newPruneSite(t, "disk")
	src := s.fill(t, "mine", fiveAges...)
	before := s.backups(t)

	var away atomic.Bool

	away.Store(true)
	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if away.Load() && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/data/") {
			w.WriteHeader(http.StatusNotFound)

			return nil
		}

		return next.Serve(w, r)
	})

	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, errUnread.Error())
	require.NotContains(t, out, errDeletes.Error(), "the server itself refused them")
	require.Len(t, s.started(t), 3)
	require.Equal(t, before, s.backups(t))
	s.restores(t, src)

	away.Store(false)

	_, err = s.prune(t)
	require.NoError(t, err)
	s.isWhole(t, src)
}

// TestHungRead: restic gives up on a read that hangs, and leaves the pack out as
// well. A client that leaves once it has all is no failure.
func TestHungRead(t *testing.T) {
	s := newSite(t, "disk")
	p := s.pruner(t)
	require.Equal(t, 200, s.add(t, "data", "a"))
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.NoError(t, p.takeInventory(t.Context()))

	pack := target{store: "s", repo: "mine", typ: "data", id: id("a")}

	// The answer has 4 bytes.
	for _, tt := range []struct {
		written string
		unread  int
	}{{"", 1}, {"full", 0}, {"no", 1}} {
		ctx, cancel := context.WithCancel(t.Context())
		p.storage = between{p.storage, func(w http.ResponseWriter, _ *http.Request, _ storage) error {
			if tt.written != "" {
				w.Header().Set("Content-Length", "4")
				io.WriteString(w, tt.written)
			}

			cancel()

			return nil
		}}

		require.NoError(t, p.answer(&counted{ResponseWriter: httptest.NewRecorder()}, pack.request(http.MethodGet).WithContext(ctx), pack))
		require.Len(t, p.unread, tt.unread, tt.written)
	}
}

// TestReadAgain: a read that fails once is no reason to stop.
func TestReadAgain(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", fiveAges...)

	var failed atomic.Bool

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/data/") && failed.CompareAndSwap(false, true) {
			return io.ErrUnexpectedEOF
		}

		return next.Serve(w, r)
	})

	_, err := s.prune(t)
	require.NoError(t, err)
	require.True(t, failed.Load())
}

// TestFull: a prune must not take a list for whole if the server could not remember
// what clients stored.
func TestFull(t *testing.T) {
	s := newSite(t, "disk")
	p := s.pruner(t)
	w := s.store.writesTo("mine")
	name := func(i int) string { return fmt.Sprintf("%064x", i) }

	for i := range maxArrivals {
		w.note("index", name(i), gone, true)
	}

	require.NoError(t, p.endInventory())
	require.Equal(t, 200, s.add(t, "index", "after many prunes"))
	require.False(t, w.forgot)
	clear(w.known["index"])

	for i := range maxArrivals {
		w.note("index", name(i), there, false)
		w.note("snapshots", name(i), gone, false)
	}

	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 1, w.count("snapshots", there), "deleted ones give way")
	require.NoError(t, p.endInventory())
	require.False(t, w.forgot)

	require.Equal(t, 200, s.add(t, "index", "of a client"))
	require.Equal(t, maxArrivals, w.count("index", there))
	require.ErrorIs(t, p.takeInventory(t.Context()), errForgot)

	// What a prune had to learn may be more than the server keeps.
	for _, f := range []fact{gone, there} {
		w.forgot = false
		w.note("index", id("of a prune"), f, true)
		require.NoError(t, p.endInventory())
		require.Equal(t, f == there, w.forgot)
	}

	require.Empty(t, w.known["index"])
	require.Len(t, w.known["snapshots"], 1)
}

// TestLearns: only a list that is good teaches, and none of a client during a hold.
func TestLearns(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 200, s.add(t, "index", "a"))

	w := s.store.writesTo("mine")

	var wrong error

	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
			if wrong == nil || typ != "index" {
				return next.Each(ctx, typ, visit)
			}

			if err := visit(id("stray"), 1, time.Now()); err != nil || wrong == errChanged { //nolint:errorlint // no error at all
				return err
			}

			return wrong
		}}
	})

	for _, wrong = range []error{errChanged, io.ErrUnexpectedEOF} {
		require.Error(t, s.pruner(t).takeInventory(t.Context()))
	}

	require.False(t, s.lists(t, "index"))

	wrong = nil

	require.NoError(t, s.pruner(t).takeInventory(t.Context()))

	require.NoError(t, os.WriteFile(s.file("index", id("late")), []byte("late"), 0o600))
	require.True(t, w.uploads.TryAcquire(everyUpload))
	require.True(t, s.lists(t, "index"))
	require.Equal(t, 1, w.count("index", there))
	w.uploads.Release(everyUpload)
	require.True(t, s.lists(t, "index"))
	require.Equal(t, 1, w.count("index", there))
	require.Equal(t, 1, w.count("index", seen))
}

// TestLateIndex: an index turns up that the prune does not know, and names packs
// that go. That a client lists it changes nothing.
func TestLateIndex(t *testing.T) {
	s := newPruneSite(t, "rclone")
	src := s.fill(t, "mine", fiveAges...)
	packs := s.packs(t)

	list := sync.OnceFunc(func() {
		if err := os.WriteFile(s.file("index", id("late")), []byte("late"), 0o600); err != nil {
			t.Error(err)
		}

		assert.Equal(t, 200, first(s.do(t, http.MethodGet, "/s/mine/index/", "")))
	})

	s.watch(func(r *http.Request) {
		if s.step() == "prune" && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/index/") {
			list()
		}
	})

	out, err := s.prune(t)
	require.ErrorIs(t, err, prune.ErrFailed)
	require.Contains(t, out, "a list of index lacks 0 and has 1 others")
	require.Subset(t, s.packs(t), packs)

	_, err = s.prune(t)
	require.NoError(t, err)
	s.isWhole(t, src)
}

// TestIndexAfterPrune: the storage gives no good answer to an index, and the client
// gives up. The index lands once a prune has deleted its packs, or ahead of one.
func TestIndexAfterPrune(t *testing.T) {
	for _, late := range []bool{true, false} {
		t.Run(fmt.Sprintf("after the prune %t", late), func(t *testing.T) {
			s := newPruneSite(t, "rclone")
			src := s.fill(t, "mine", 0)
			addFile(t, src)

			var (
				once sync.Once
				held *http.Request
			)

			ctx, leave := context.WithCancel(t.Context())
			defer leave()

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				first := false

				if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/index/") {
					once.Do(func() {
						first = true
						content, err := io.ReadAll(r.Body)
						if err != nil {
							t.Error(err)
						}

						held = r.Clone(context.WithoutCancel(r.Context()))
						held.Body = io.NopCloser(bytes.NewReader(content))
					})
				}

				if first {
					leave()

					return io.ErrUnexpectedEOF
				}

				return next.Serve(w, r)
			})

			require.Error(t, ends(t, s.backup(ctx, t, s.url, src)))
			require.Empty(t, s.locks(t))
			require.NotNil(t, held)

			land := func() {
				st, err := s.store.open("mine", true)
				require.NoError(t, err)
				require.NoError(t, st.Serve(&result{}, held))
				require.FileExists(t, s.file("index", filepath.Base(held.URL.Path)))
			}
			if !late {
				land()
				require.True(t, s.lists(t, "index"))
			}

			packs := len(s.packs(t))
			_, err := s.prune(t)
			require.NoError(t, err)
			require.Less(t, len(s.packs(t)), packs)

			if late {
				land()
				require.False(t, s.shows(t, "index", filepath.Base(held.URL.Path)), "a backup would build on it")

				_, err = s.prune(t)
				require.NoError(t, err)
			}

			require.NoError(t, ends(t, s.backup(t.Context(), t, s.url, src)))
			require.Len(t, s.snapshots(t), 2)
			s.must(t, "mine", "check", "--read-data")
			s.must(t, "mine", "restore", "latest", "--target", t.TempDir())
		})
	}
}

// TestFalseDelete: the storage says once that it deleted an index, or never had it,
// and it is there. The next prune settles that, and no person has to.
func TestFalseDelete(t *testing.T) {
	start := newPruneSite(t, "disk")
	src := start.fill(t, "mine", fiveAges...)

	for code, listed := range map[int]bool{http.StatusOK: false, http.StatusNotFound: true} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			s := start.copy(t, "rclone")

			var name atomic.Pointer[string]

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/index/") && name.CompareAndSwap(nil, new(filepath.Base(r.URL.Path))) {
					w.WriteHeader(code)

					return nil
				}

				return next.Serve(w, r)
			})

			_, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Equal(t, listed, s.shows(t, "index", *name.Load()))

			_, err = s.prune(t)
			require.NoError(t, err)
			require.True(t, s.lists(t, "index"))
			s.isWhole(t, src)
		})
	}
}

// TestStrayName: a wrong list of a client or of the metric stops one prune at most.
// What a client stored has to be there each time.
func TestStrayName(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.NoError(t, os.WriteFile(s.file("snapshots", id("stray")), []byte("stray"), 0o600))

	_, err := s.store.lastArrival(t.Context(), "mine")
	require.NoError(t, err)
	require.NoError(t, os.Remove(s.file("snapshots", id("stray"))))
	require.ErrorIs(t, s.pruner(t).takeInventory(t.Context()), errChanged)
	require.NoError(t, s.pruner(t).takeInventory(t.Context()))

	// The packs of an index may be gone by the time it is back.
	require.NoError(t, os.WriteFile(s.file("index", id("stray")), []byte("stray"), 0o600))
	require.True(t, s.lists(t, "index"))
	require.NoError(t, os.Remove(s.file("index", id("stray"))))
	require.ErrorIs(t, s.pruner(t).takeInventory(t.Context()), errChanged)
	require.NoError(t, s.pruner(t).takeInventory(t.Context()))
	require.NoError(t, os.WriteFile(s.file("index", id("stray")), []byte("stray"), 0o600))
	require.False(t, s.shows(t, "index", id("stray")))
	require.NoError(t, s.pruner(t).takeInventory(t.Context()))

	// Two that have to be there: a client stored one, and a prune saw the other.
	for name, store := range map[string]func(){
		"own": func() { require.Equal(t, 200, s.add(t, "snapshots", "own")) },
		"confirmed": func() {
			require.NoError(t, os.WriteFile(s.file("snapshots", id("confirmed")), []byte("confirmed"), 0o600))
			require.NoError(t, s.pruner(t).takeInventory(t.Context()))
		},
	} {
		store()
		require.NoError(t, os.Remove(s.file("snapshots", id(name))))

		for range 2 {
			require.ErrorIs(t, s.pruner(t).takeInventory(t.Context()), errChanged, name)
		}

		require.NoError(t, os.WriteFile(s.file("snapshots", id(name)), []byte(name), 0o600))
	}
}

// TestHiddenForLong: the server knows a backup only from a list, and then the lists
// lack it for more than one run. By its name it can be read.
func TestHiddenForLong(t *testing.T) {
	s := newPruneSite(t, "rclone")
	s.fill(t, "mine", 10*time.Hour, 0)
	newest := s.snapshots(t)[1]

	_, err := s.store.lastArrival(t.Context(), "mine")
	require.NoError(t, err)

	var hidden, broken atomic.Bool

	hidden.Store(true)
	s.hide(func(typ, name string) bool { return hidden.Load() && typ == "snapshots" && name == newest })
	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if broken.Load() && r.Method == http.MethodHead && filepath.Base(r.URL.Path) == newest {
			return io.ErrUnexpectedEOF
		}

		return next.Serve(w, r)
	})

	before := s.mine(t)

	for _, fails := range []bool{false, true, false} {
		broken.Store(fails)

		out, err := s.prune(t)
		require.ErrorIs(t, err, prune.ErrFailed)
		require.Contains(t, out, "a list of snapshots lacks 1 and has 0 others")
		require.Empty(t, s.started(t))
		require.Equal(t, before, s.mine(t))
	}

	hidden.Store(false)

	_, err = s.prune(t)
	require.NoError(t, err)
	s.must(t, "mine", "check", "--read-data")
	s.must(t, "mine", "restore", newest, "--target", t.TempDir())
}

// TestAwayMeanwhile: on a disk that just went away no file is there by its name.
func TestAwayMeanwhile(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.NoError(t, os.WriteFile(s.file("snapshots", id("seen")), []byte("seen"), 0o600))
	require.True(t, s.lists(t, "snapshots"))
	s.hide(func(_, name string) bool { return name == id("seen") })
	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		store := filepath.Join(s.root, "s")
		if err := errors.Join(os.Rename(store, store+"-away"), os.Mkdir(store, 0o700)); err != nil {
			return err
		}

		return next.Serve(w, r)
	})

	require.ErrorIs(t, s.pruner(t).takeInventory(t.Context()), errChanged)
	require.Equal(t, 1, s.store.writesTo("mine").count("snapshots", seen))
}

// TestReturnedPack: the storage says that it deleted packs, and does so later or
// never. The next prune must not drop a good copy for one of them.
func TestReturnedPack(t *testing.T) {
	for _, way := range []string{"never", "later", "in use"} {
		t.Run(way, func(t *testing.T) {
			s := newPruneSite(t, "rclone")
			src := s.fill(t, "mine", fiveAges...)

			var (
				lazy atomic.Bool
				mu   sync.Mutex
				late = map[string]bool{}
			)

			lazy.Store(true)
			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if lazy.Load() && r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/data/") {
					mu.Lock()
					defer mu.Unlock()

					late[filepath.Base(r.URL.Path)] = true

					return nil
				}

				return next.Serve(w, r)
			})

			old := bringBack(t, s, src)
			out, err := s.prune(t)
			require.ErrorIs(t, err, prune.ErrFailed)
			require.Contains(t, out, "which a prune deleted")

			require.NotEmpty(t, late)

			if way == "in use" {
				// A client names them again, and its next backup builds on them. It
				// fails, as it may not delete the old index.
				out, err := runRestic(t, "rest:"+s.url+"/s/mine/", "repair", "index")
				require.Error(t, err)
				require.Contains(t, out, "adding pack file to index")
			}

			require.NoError(t, ends(t, s.backup(t.Context(), t, s.url, old)))
			lazy.Store(way == "later")

			out, err = s.prune(t)
			require.Contains(t, out, "packs are there that an earlier run deleted or could not store")

			switch way {
			case "never":
				require.NoError(t, err)
			case "later":
				require.ErrorIs(t, err, prune.ErrFailed)
				require.Contains(t, out, "which a prune deleted")
				lazy.Store(false)

				for pack := range late {
					require.NoError(t, os.Remove(s.file("data", pack)))
				}

				_, err = s.prune(t)
				require.NoError(t, err)
			case "in use":
				require.ErrorIs(t, err, prune.ErrFailed)
				require.Equal(t, "check", s.step())
				s.must(t, "mine", "repair", "index")
			}

			for pack := range late {
				_, err := os.Stat(s.file("data", pack))
				require.Equal(t, way == "in use", err == nil)
			}

			s.isWhole(t, old)
		})
	}
}

// TestSentAgain: the storage has a new pack or index, but the read ahead of the
// answer fails. restic then deletes it and sends the same again. If the storage got
// that delete, it could do it after the originals are gone. If no read is good, or
// the storage damaged the object, the run fails, and the next one has to pass.
func TestSentAgain(t *testing.T) {
	start := newPruneSite(t, "disk")
	src := start.fill(t, "mine", fiveAges...)

	for _, tt := range []struct{ typ, way string }{
		{"data", "once"},
		{"data", "always"},
		{"data", "damaged"},
		{"data", "needed"},
		{"index", "once"},
		{"index", "always"},
		{"index", "damaged"},
	} {
		t.Run(tt.typ+" "+tt.way, func(t *testing.T) {
			s := start.copy(t, "rclone")
			ctx, leave := context.WithCancel(t.Context())

			defer leave()

			var (
				mu             sync.Mutex
				name           string
				reads, deletes int
			)

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				mu.Lock()
				defer mu.Unlock()

				if name == "" && r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/"+tt.typ+"/") {
					name = r.URL.Path

					err := next.Serve(w, r)
					if tt.way == "damaged" {
						file := s.file(tt.typ, filepath.Base(name))

						content, readErr := os.ReadFile(file)
						if readErr == nil {
							content[0] ^= 1 // not the end, where a pack says what it has
							readErr = os.WriteFile(file, content, 0o600)
						}

						err = errors.Join(err, readErr)
					}

					return err
				}

				switch {
				case r.URL.Path != name || ctx.Err() != nil:
				case r.Method == http.MethodDelete && reads > 0 && (tt.typ == "data" || s.step() == "repair"):
					deletes++
					leave() // or restic tries for minutes
				case r.Method == http.MethodGet && (reads == 0 || tt.way != "once"):
					if reads++; reads == 3 {
						leave()
					}

					if tt.way != "damaged" {
						return io.ErrUnexpectedEOF
					}
				}

				return next.Serve(w, r)
			})

			_, err := s.pruneWith(ctx, t, "mine")
			require.Positive(t, reads)
			require.Zero(t, deletes)

			file := s.file(tt.typ, filepath.Base(name))

			if tt.way != "once" {
				require.Error(t, err)
				s.awaitRelease(t)
				require.FileExists(t, file)

				if tt.way == "needed" {
					// The storage loses the packs that this one was to replace.
					c := s.copy(t, "disk")
					c.must(t, "mine", "repair", "index")
					c.must(t, "mine", "prune")
					require.FileExists(t, c.file("data", filepath.Base(name)))

					kept := c.packs(t)
					for _, pack := range s.packs(t) {
						if !slices.Contains(kept, pack) {
							require.NoError(t, os.Remove(filepath.Join(s.dir("mine"), pack)))
						}
					}
				}

				_, err = s.prune(t)
			}

			if tt.way == "needed" {
				require.ErrorIs(t, err, prune.ErrFailed)
				require.Equal(t, "check", s.step())
				require.FileExists(t, file)
				s.must(t, "mine", "repair", "index")
			} else {
				require.NoError(t, err)
			}

			switch {
			case tt.way == "always" || tt.way == "damaged":
				require.NoFileExists(t, file)
			case tt.typ == "data":
				require.FileExists(t, file)
			}

			s.isWhole(t, src)
		})
	}
}

// TestGoneStaysGone: what a prune deleted does not count as stored again in that
// run, whether the storage still has it or not. The next run may store it.
func TestGoneStaysGone(t *testing.T) {
	for _, late := range []bool{true, false} {
		s := newSite(t, "disk")
		for _, typ := range []string{"snapshots", "index", "data"} {
			require.Equal(t, 200, s.add(t, typ, "a"))
		}

		p := s.pruner(t)
		require.NoError(t, p.takeInventory(t.Context()))

		send := func() int {
			w := httptest.NewRecorder()
			p.serveLocal(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/s/mine/index/"+id("a"), strings.NewReader("a")))

			return w.Code
		}

		require.Equal(t, 200, send(), "a retry")
		require.NoError(t, p.removeObject(t.Context(), "index", id("a")))

		if late {
			require.NoError(t, os.WriteFile(s.file("index", id("a")), []byte("a"), 0o600))
		}

		require.Equal(t, 503, send())
		require.NoError(t, p.endInventory())

		p = s.pruner(t)
		require.NoError(t, p.takeInventory(t.Context()))
	}
}

// TestDeletedForGood: the server forgets a deleted pack once a first list lacks it.
func TestDeletedForGood(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 200, s.add(t, "data", "a"))
	require.Equal(t, 200, s.add(t, "data", "late"))

	w := s.store.writesTo("mine")

	for run, left := range []int{2, 1} {
		p := s.pruner(t)
		require.NoError(t, p.takeInventory(t.Context()))

		if run == 0 {
			require.NoError(t, p.removeObject(t.Context(), "data", id("a")))
			require.NoError(t, p.removeObject(t.Context(), "data", id("late")))
			require.NoError(t, os.WriteFile(s.file("data", id("late")), []byte("late"), 0o600))
		}

		require.NoError(t, p.endInventory())
		require.Len(t, w.deleted, left)
	}
}

// TestReturnedSnapshot: a deleted snapshot that old lists still have stops one more
// prune at most.
func TestReturnedSnapshot(t *testing.T) {
	for _, before := range []fact{0, gone, leaving} { // 0 is after a restart
		s := newSite(t, "disk")
		require.Equal(t, 200, s.add(t, "snapshots", "a"))
		require.Equal(t, 200, s.add(t, "snapshots", "b"))
		s.store.writesTo("mine").note("snapshots", id("b"), before, true)

		for range 3 {
			p := s.pruner(t)
			require.NoError(t, p.takeInventory(t.Context()))
			require.NoError(t, p.endInventory())
		}

		require.NoError(t, os.Remove(s.file("snapshots", id("b"))))

		require.ErrorIs(t, s.pruner(t).takeInventory(t.Context()), errChanged)
		require.NoError(t, s.pruner(t).takeInventory(t.Context()))
	}
}

// TestReturnedForGood: a prune kept it and read all of it, so it has to be there.
func TestReturnedForGood(t *testing.T) {
	s := newPruneSite(t, "disk")
	s.fill(t, "mine", 0)
	name := s.snapshots(t)[0]
	w := s.store.writesTo("mine")
	w.note("snapshots", name, leaving, true)

	_, err := s.prune(t)
	require.NoError(t, err)

	f, _ := w.fact("snapshots", name)
	require.Equal(t, there, f)
}

// TestLeavingIndex: no pack goes while an old index may still be there.
func TestLeavingIndex(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 200, s.add(t, "index", "a"))
	require.Equal(t, 200, s.add(t, "data", "a"))

	p := s.pruner(t)
	require.NoError(t, p.takeInventory(t.Context()))
	p.writesTo("mine").note("index", id("a"), leaving, true)

	pack := target{store: "s", repo: "mine", typ: "data", id: id("a")}
	require.ErrorIs(t, p.answer(&counted{ResponseWriter: httptest.NewRecorder()}, pack.request(http.MethodDelete), pack), errChanged)
	require.FileExists(t, s.file("data", id("a")))
}

// TestReturnedIndex: packs of an index that comes back may be gone. A prune that
// did not get to delete it again must not leave it to clients.
func TestReturnedIndex(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 200, s.add(t, "index", "a"))
	s.store.writesTo("mine").note("index", id("a"), gone, true)

	p := s.pruner(t)
	require.NoError(t, p.takeInventory(t.Context()))
	require.True(t, s.shows(t, "index", id("a")), "the prune has to see it")
	require.NoError(t, p.endInventory())
	require.False(t, s.shows(t, "index", id("a")))
}

// TestDeletedIndexAgain: a client sends an index that a prune deleted, and the
// storage gives no good answer and stores it late. It stays hidden.
func TestDeletedIndexAgain(t *testing.T) {
	s := newSite(t, "disk")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))
	require.Equal(t, 200, s.add(t, "index", "old"))

	p := s.pruner(t)
	require.NoError(t, p.takeInventory(t.Context()))
	require.NoError(t, p.removeObject(t.Context(), "index", id("old")))
	require.NoError(t, p.endInventory())

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if r.Method == http.MethodPost {
			return io.ErrUnexpectedEOF
		}

		return next.Serve(w, r)
	})

	require.Equal(t, 502, s.add(t, "index", "old"))
	require.NoError(t, os.WriteFile(s.file("index", id("old")), []byte("old"), 0o600))
	require.False(t, s.shows(t, "index", id("old")), "a backup would build on it")
}

// TestConfigHides: the cloud has the config at first, and then not. The one that
// comes must not replace it.
func TestConfigHides(t *testing.T) {
	s := newSite(t, "rclone")
	require.Equal(t, 200, s.add(t, "snapshots", "a"))

	before := s.tree(t)

	var looks atomic.Int64

	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if r.URL.Path == "/config" && r.Method == http.MethodHead && looks.Add(1) > 1 {
			w.WriteHeader(http.StatusNotFound)

			return nil
		}

		return next.Serve(w, r)
	})

	require.Equal(t, 403, first(s.do(t, http.MethodPost, "/s/mine/config", "another")))
	require.Greater(t, looks.Load(), int64(1))
	require.Equal(t, before, s.tree(t))
}

// TestConfigOfUsed: a cloud says that there is no config, and would replace the one
// that it has.
func TestConfigOfUsed(t *testing.T) {
	for name, hidden := range map[string]bool{"lists": false, "memory": true} {
		t.Run(name, func(t *testing.T) {
			s := newSite(t, "rclone")

			var away atomic.Bool

			s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
				if away.Load() && r.URL.Path == "/config" && r.Method == http.MethodHead {
					w.WriteHeader(http.StatusNotFound)

					return nil
				}

				return next.Serve(w, r)
			})
			s.hide(func(string, string) bool { return hidden && away.Load() })

			for _, typ := range []string{"snapshots", "index", "data"} {
				post := func(path, body string) int {
					return first(s.do(t, http.MethodPost, "/s/missing/"+path, body))
				}

				require.NoError(t, os.RemoveAll(filepath.Join(s.root, "s", "missing")))
				s.store.writesTo("missing").known = noFacts()
				away.Store(false)
				require.Equal(t, 200, post("keys/"+id("key"), "key"))
				require.Equal(t, 200, post("config", "config"))

				if hidden && typ == "data" {
					continue // the server does not remember these
				}

				require.Equal(t, 200, post(typ+"/"+id("x"), "x"))

				if !hidden {
					s.store.writesTo("missing").known = noFacts()
				}

				before := s.tree(t)

				away.Store(true)

				for _, path := range []string{"config", "keys/" + id("second"), "?create=true"} {
					require.Equal(t, 403, post(path, "second"), "%s: %s", typ, path)
				}

				require.Equal(t, before, s.tree(t))
			}
		})
	}
}
