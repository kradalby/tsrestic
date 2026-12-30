package serve

import (
	"encoding/json/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// widest remembers the longest write.
type widest struct {
	*httptest.ResponseRecorder

	bytes int
}

func (w *widest) Write(p []byte) (int, error) {
	w.bytes = max(w.bytes, len(p))

	return w.ResponseRecorder.Write(p)
}

// TestListIsNotHeld: a list goes out as it is read, whatever its length.
func TestListIsNotHeld(t *testing.T) {
	s := newSite(t, "disk")
	want := map[string]int64{}
	mine, err := s.store.repository("mine", false)
	require.NoError(t, err)

	for i := range 3000 {
		name := id(strconv.Itoa(i))
		for _, typ := range []string{"data", "index"} {
			require.NoError(t, os.MkdirAll(filepath.Dir(s.file(typ, name)), 0o700))
			require.NoError(t, os.WriteFile(s.file(typ, name), make([]byte, i%7), 0o600))
		}

		want[name] = int64(i % 7)
	}

	for _, typ := range []string{"data", "index", "locks"} {
		w := &widest{ResponseRecorder: httptest.NewRecorder()}
		require.NoError(t, list(t.Context(), w, mine, typ))
		require.Less(t, w.bytes, 1<<10)

		var blobs []struct {
			Name string
			Size int64
		}

		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &blobs, json.MatchCaseInsensitiveNames(true)))

		got := map[string]int64{}
		for _, b := range blobs {
			got[b.Name] = b.Size
		}

		if typ == "locks" {
			require.JSONEq(t, "[]", w.Body.String())
		} else {
			require.Len(t, blobs, len(want))
			require.Equal(t, want, got)
		}
	}
}

// TestArrivalMetric: the storage says when a snapshot came, so a restart loses
// nothing.
func TestArrivalMetric(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend string) {
		s := newSite(t, backend)

		values := func(s *Server) map[string]float64 {
			t.Helper()

			families, err := s.gather.Gather()
			require.NoError(t, err)

			got := map[string]float64{}

			for _, f := range families {
				if f.GetName() != "tsrestic_snapshot_arrival_timestamp_seconds" {
					continue
				}

				for _, m := range f.GetMetric() {
					// The labels are sorted by their name.
					require.Equal(t, "n", m.GetLabel()[2].GetValue())
					got[m.GetLabel()[1].GetValue()+"/"+m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
				}
			}

			return got
		}

		store := func(content string, at int64) {
			file := s.file("snapshots", content)
			require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
			require.NoError(t, os.Chtimes(file, time.Unix(at, 0), time.Unix(at, 0)))
		}
		for i, at := range []int64{1000, 3000, 2000} {
			store(id(strconv.Itoa(i)), at)
		}

		if backend == "disk" {
			store(id("part")+".rest-server-temp123", 9000)
		}

		// No repositories.
		require.NoError(t, os.WriteFile(filepath.Join(s.root, "s", "file"), nil, 0o600))
		require.NoError(t, os.Mkdir(filepath.Join(s.root, "s", "no+name"), 0o700))
		require.NoError(t, os.Mkdir(filepath.Join(s.root, "s", "empty"), 0o700))

		// As for clients, who may add meanwhile: a prune compares two lists.
		first := s.open.Load()
		forClients := func(repo string, appendOnly bool) (storage, error) {
			require.True(t, appendOnly)

			return (*first)(repo, appendOnly)
		}
		s.open.Store(&forClients)

		repos := s.readArrivals(t.Context(), "n", "s", nil)
		require.ElementsMatch(t, []string{"mine", "other", "empty"}, repos)
		require.Equal(t, map[string]float64{"s/mine": 3000}, values(s.Server))

		again, err := New(s.conf, prometheus.NewRegistry(), s.log)
		require.NoError(t, err)
		again.readArrivals(t.Context(), "n", "s", nil)
		again.readArrivals(t.Context(), "n", "side", nil)
		require.Equal(t, map[string]float64{"s/mine": 3000}, values(again))

		// What cannot be read keeps its value.
		open := s.open.Load()

		s.wrap(func(next storage) storage { return breaks{next} })
		s.readArrivals(t.Context(), "n", "s", repos)
		s.open.Store(open)
		require.Equal(t, map[string]float64{"s/mine": 3000}, values(s.Server))

		if backend == "disk" {
			mark := filepath.Join(s.root, "s", marker)
			require.NoError(t, os.Remove(mark))
			require.Equal(t, repos, s.readArrivals(t.Context(), "n", "s", repos))
			require.Equal(t, map[string]float64{"s/mine": 3000}, values(s.Server))
			require.NoError(t, os.WriteFile(mark, nil, 0o600))
		}

		require.NoError(t, os.RemoveAll(filepath.Join(s.root, "s", "mine")))
		s.readArrivals(t.Context(), "n", "s", repos)
		require.Empty(t, values(s.Server))
	})
}
