// Package prune asks a server to prune a repository. How that is done, and which
// snapshots stay, only the server decides.
package prune

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// Query is what the server knows the call by.
	Query = "prune=true"
	// Done is the last line of an answer, and only after all went well. The
	// status of the answer is out long before that.
	Done = "tsrestic: prune done"
	// MaxPassword is the longest password that a server takes, in bytes.
	MaxPassword = 4 << 10
)

// acceptTime is what a server gets to accept a call. Its first certificate takes
// a while to make.
var acceptTime = 2 * time.Minute

var (
	// ErrURL means that the repository is not named by a plain URL.
	ErrURL = errors.New("not http(s)://<host>/<store>/<repo>")
	// ErrPassword means that no server would take the password.
	ErrPassword = errors.New("the password is blank or too long")
	// ErrSilent means that the server never got the password.
	ErrSilent = errors.New("the server did not accept the call in time")
	// ErrRefused means that nothing was started.
	ErrRefused = errors.New("the server refused")
	// ErrCutOff means that nobody can say what became of the run.
	ErrCutOff = errors.New("the answer ended early")
	// ErrFailed means that the server gave up.
	ErrFailed = errors.New("the prune failed")
)

// consented is a body that nobody can read ahead of the consent of the server.
type consented struct {
	io.Reader

	given *atomic.Bool
}

func (c consented) Read(p []byte) (int, error) {
	if !c.given.Load() {
		return 0, ErrSilent
	}

	return c.Reader.Read(p)
}

// Ask sends the password of the repository to its server, and copies to out what
// the server says until it is done.
func Ask(ctx context.Context, repo string, password []byte, out io.Writer) error {
	u, err := url.Parse(repo)
	// Not the error itself, which has the URL and so what may be a password in it.
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return ErrURL
	}

	if len(password) > MaxPassword || len(bytes.TrimSpace(password)) == 0 {
		return ErrPassword
	}

	u.Path = strings.TrimSuffix(u.Path, "/") + "/"
	u.RawQuery = Query

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// From the first packet to the consent, or a server that hangs would never
	// let the timer of the client try again.
	silent := time.AfterFunc(acceptTime, func() { cancel(ErrSilent) })

	var given atomic.Bool

	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got100Continue: func() {
		if silent.Stop() {
			given.Store(true)
		}
	}})

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), consented{bytes.NewReader(password), &given})
	if err != nil {
		return fmt.Errorf("asking for a prune: %w", err)
	}

	req.ContentLength = int64(len(password))

	// The password leaves only once the server wants it. Without Close, net/http
	// sends it after a refusal too, to use the connection again.
	req.Header.Set("Expect", "100-continue")

	req.Close = true

	// The bare transport takes no proxy and follows no redirect. After
	// ExpectContinueTimeout it asks for the body all the same, and gets none.
	transport := &http.Transport{ExpectContinueTimeout: 2 * acceptTime, Protocols: new(http.Protocols)}
	// HTTP/2 has rules of its own for all this.
	transport.Protocols.SetHTTP1(true)
	// A dial goes on without its request.
	defer transport.CloseIdleConnections()

	resp, err := transport.RoundTrip(req)
	silent.Stop()

	if err != nil {
		return fmt.Errorf("asking for a prune: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusSwitchingProtocols {
		// What follows is no text, and no deadline ends a read of it.
		return fmt.Errorf("%w: %s", ErrRefused, resp.Status)
	}

	if resp.StatusCode != http.StatusOK {
		// The text may never come.
		defer time.AfterFunc(acceptTime, func() { cancel(ErrSilent) }).Stop()

		text, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))

		return fmt.Errorf("%w: %s: %s", ErrRefused, resp.Status, bytes.TrimSpace(text))
	}

	last := ""

	for lines := bufio.NewReader(resp.Body); ; {
		line, err := lines.ReadString('\n')
		if line != "" {
			last = line

			if _, err := io.WriteString(out, line); err != nil {
				return fmt.Errorf("passing on the answer: %w", err)
			}
		}

		switch {
		case errors.Is(err, io.EOF) && last == Done+"\n":
			return nil
		case errors.Is(err, io.EOF):
			return ErrFailed
		case err != nil:
			return fmt.Errorf("%w: %w", ErrCutOff, err)
		}
	}
}
