package serve

import (
	"encoding/json/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"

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
	mine, err := s.store.repository("mine")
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
