package serve

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
)

// everyUpload is more than there can be at a time.
const everyUpload = math.MaxInt64

// listen opens the repository to the restic of a prune, with the deletes that it
// needs, on a socket that only this user can reach. closeSocket waits for the
// requests that still run. On a disk that hangs that has no end.
func (p *pruner) listen(ctx context.Context) (socket string, closeSocket func(), err error) {
	// systemd removes what a killed server leaves there.
	dir, err := os.MkdirTemp(os.Getenv("RUNTIME_DIRECTORY"), "prune")
	if err != nil {
		return "", nil, fmt.Errorf("opening a socket: %w", err)
	}

	socket = filepath.Join(dir, "sock")

	ln, err := new(net.ListenConfig).Listen(ctx, "unix", socket)
	if err != nil {
		return "", nil, fmt.Errorf("opening a socket: %w", errors.Join(err, os.RemoveAll(dir)))
	}

	srv := httpServer(http.HandlerFunc(p.serveLocal), p.log)

	go srv.Serve(ln) //nolint:errcheck // ends by Shutdown

	return socket, func() {
		srv.Shutdown(context.WithoutCancel(ctx)) //nolint:errcheck // it has no deadline
		os.RemoveAll(dir)
	}, nil
}

func (p *pruner) serveLocal(w http.ResponseWriter, r *http.Request) {
	res := &counted{ResponseWriter: w}

	ctx, cancel := context.WithTimeout(r.Context(), requestTime)
	defer cancel()

	var err error = errPath

	switch t, parsed := parse(r.RequestURI); {
	case !parsed:
	case t.name() != p.target.name():
		err = errNoRepo
	case !localAction(r.Method, t):
		err = errRule
	default:
		_, err = p.serve(res, r.WithContext(ctx), t)
		// A pack that restic stores again after all is not one that is left.
		if r.Method == http.MethodDelete || r.Method == http.MethodPost && err == nil {
			p.deleted(t, err)
		}
	}

	if err != nil {
		res.refuse(p.log.With("listener", "local"), r, err)
	}
}

// localAction says whether restic may send a request during a prune: all that a
// client may, and to delete what it replaces or forgets.
func localAction(method string, t target) bool {
	_, possible := action(method, t)

	return t.typ != typPrune && (possible || method == http.MethodDelete && t.id != "" && t.typ != typKeys)
}
