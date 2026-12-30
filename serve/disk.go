package serve

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/restic/rest-server/repo"

	"github.com/kradalby/tsrestic/remote"
)

// disk stores a repository in a local directory.
type disk struct {
	dir     string
	handler http.Handler
}

func newDisk(dir string, appendOnly bool, warned *sync.Once) (*disk, error) {
	h, err := repo.New(dir, repo.Options{AppendOnly: appendOnly, FsyncWarning: warned})
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", dir, err)
	}

	return &disk{dir: dir, handler: h}, nil
}

func (d *disk) Serve(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodPost && r.URL.Path == "/config" {
		return d.putConfig(w, r.Body)
	}

	if r.Method == http.MethodDelete {
		// rest-server calls it deleted if there is none.
		head, there := r.Clone(r.Context()), result{}
		head.Method = http.MethodHead
		d.handler.ServeHTTP(&there, head)

		if there.status() == http.StatusNotFound {
			w.WriteHeader(http.StatusNotFound)

			return nil
		}
	}

	d.handler.ServeHTTP(w, r)

	return nil
}

// putConfig does not leave it to rest-server, which writes it in place: nobody
// could replace the part of one that a crash leaves.
func (d *disk) putConfig(w http.ResponseWriter, body io.Reader) error {
	f, err := os.CreateTemp(d.dir, "config.rest-server-temp")
	if err != nil {
		return fmt.Errorf("storing the config: %w", err)
	}
	defer os.Remove(f.Name())

	_, err = io.Copy(f, body)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return fmt.Errorf("storing the config: %w", err)
	}

	// Unlike a rename it replaces nothing.
	err = os.Link(f.Name(), filepath.Join(d.dir, "config"))
	if errors.Is(err, os.ErrExist) {
		w.WriteHeader(http.StatusForbidden)

		return nil
	}

	if err != nil {
		return fmt.Errorf("storing the config: %w", err)
	}

	return nil
}

// Each does not leave it to rest-server, which collects all names first. A
// client that adds small objects for long enough makes that more than the
// process may hold.
func (d *disk) Each(ctx context.Context, typ string, visit remote.Visit) error {
	dir := filepath.Join(d.dir, typ)
	file := func(st os.FileInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		// A part of an upload, which a kill leaves behind.
		if strings.Contains(st.Name(), ".rest-server-temp") {
			return nil
		}

		return visit(st.Name(), st.Size(), st.ModTime())
	}

	top := file

	if typ == "data" {
		top = func(st os.FileInfo) error {
			if !st.IsDir() {
				return nil
			}

			return eachFile(filepath.Join(dir, st.Name()), file)
		}
	}

	err := eachFile(dir, top)
	if errors.Is(err, os.ErrNotExist) {
		// A repository without the directory is broken, which is another matter.
		if _, err := os.Stat(filepath.Join(d.dir, "config")); errors.Is(err, os.ErrNotExist) {
			return errNoRepo
		}
	}

	return err
}

// eachFile calls f for every entry of a directory, and holds only a few at a
// time. One that goes meanwhile was a lock or part of an upload.
func eachFile(dir string, f func(os.FileInfo) error) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()

	for {
		entries, err := d.ReadDir(1024)

		for _, e := range entries {
			st, err := e.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}

			if err != nil {
				return err
			}

			if err := f(st); err != nil {
				return err
			}
		}

		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return err
		}
	}
}

// directories returns the names of the directories in dir.
func directories(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	var names []string

	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}

	return names, nil
}
