package serve

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/remote"
)

// lists is a storage with a test before its lists.
type lists struct {
	storage

	each func(ctx context.Context, typ string, visit remote.Visit, next storage) error
}

func (l lists) Each(ctx context.Context, typ string, visit remote.Visit) error {
	return l.each(ctx, typ, visit, l.storage)
}

// hide leaves names out of the lists for which match is true.
func (s *site) hide(match func(typ, name string) bool) {
	s.wrap(func(next storage) storage {
		return lists{next, func(ctx context.Context, typ string, visit remote.Visit, next storage) error {
			return next.Each(ctx, typ, func(name string, size int64, at time.Time) error {
				if match(typ, name) {
					return nil
				}

				return visit(name, size, at)
			})
		}}
	})
}

// TestHiddenLock: what waits for clients does not rely on the list of a cloud.
func TestHiddenLock(t *testing.T) {
	s := newSite(t, "disk")
	p := s.pruner(t)

	live := func(want int) {
		t.Helper()

		got, err := p.liveLocks(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	var broken bool

	s.hide(func(typ, _ string) bool { return typ == typLocks })
	s.intercept(func(w http.ResponseWriter, r *http.Request, next storage) error {
		if broken && r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusInternalServerError)

			return nil
		}

		return next.Serve(w, r)
	})

	p = s.pruner(t)

	remove := func() int { return first(s.do(t, http.MethodDelete, "/s/mine/locks/"+id("a lock"), "")) }

	live(0)
	require.Equal(t, 200, s.add(t, "locks", "a lock"))
	live(1)

	broken = true

	require.Equal(t, 502, remove())
	live(1)

	broken = false

	require.Equal(t, 200, remove())
	live(0)

	// The client is gone for long.
	w := s.store.writesTo("mine")
	w.addLock(id("a lock"), time.Now().Add(-36*time.Minute), false)
	live(0)
	require.Empty(t, w.locks)

	// A client cannot fill the memory with them.
	for i := range maxArrivals {
		w.locks[strconv.Itoa(i)] = time.Now()
	}

	require.Equal(t, 503, s.add(t, "locks", "a lock"))
	require.NoFileExists(t, s.file("locks", id("a lock")))

	// The dead ones make room.
	w.locks["0"] = time.Now().Add(-36 * time.Minute)

	require.Equal(t, 200, s.add(t, "locks", "a lock"))
}

// TestLockTime: nobody can say that such a lock is dead.
func TestLockTime(t *testing.T) {
	for _, at := range []time.Time{{}, time.Now().Add(time.Hour)} {
		s := newSite(t, "disk")
		s.wrap(func(next storage) storage {
			return lists{next, func(_ context.Context, _ string, visit remote.Visit, _ storage) error {
				return visit(id("a lock"), 1, at)
			}}
		})
		s.intercept(func(http.ResponseWriter, *http.Request, storage) error {
			t.Error("a request")

			return nil
		})

		live, err := s.pruner(t).liveLocks(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, live)
	}
}
