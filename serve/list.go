package serve

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"time"
)

// list writes the names and sizes of a type's objects as they come.
func list(ctx context.Context, w io.Writer, r *repository, typ string) error {
	sep := "["

	if err := r.storage.Each(ctx, typ, func(name string, size int64, _ time.Time) error {
		blob, err := json.Marshal(struct {
			Name string `json:"name"`
			Size int64  `json:"size"`
		}{name, size})
		if err != nil {
			return fmt.Errorf("listing %s: %w", typ, err)
		}

		_, err = fmt.Fprintf(w, "%s%s", sep, blob)
		sep = ","

		return err
	}); err != nil {
		return err
	}

	if sep == "[" {
		_, err := io.WriteString(w, "[]")

		return err
	}

	_, err := io.WriteString(w, "]")

	return err
}
