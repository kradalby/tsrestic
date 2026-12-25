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
	"net/url"
	"strings"
	"time"
)

const (
	// Query is what the server knows the call by.
	Query = "prune=true"
	// Done is the last line of an answer, and only after all went well. The
	// status of the answer is out long before that.
	Done = "tsrestic: prune done"
)

var (
	// ErrURL means that the repository is not named by a plain URL.
	ErrURL = errors.New("not http(s)://<host>/<store>/<repo>")
	// ErrRefused means that nothing was started.
	ErrRefused = errors.New("the server refused")
	// ErrCutOff means that nobody can say what became of the run.
	ErrCutOff = errors.New("the answer ended early")
	// ErrFailed means that the server gave up.
	ErrFailed = errors.New("the prune failed")
)

// Ask sends the password of the repository to its server, and copies to out what
// the server says until it is done.
func Ask(ctx context.Context, repo string, password []byte, out io.Writer) error {
	u, err := url.Parse(repo)
	// Not the error itself, which has the URL and so what may be a password in it.
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return ErrURL
	}

	u.Path = strings.TrimSuffix(u.Path, "/") + "/"
	u.RawQuery = Query

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(password))
	if err != nil {
		return fmt.Errorf("asking for a prune: %w", err)
	}

	// The password leaves only once the server wants it, so never if it refuses.
	req.Header.Set("Expect", "100-continue")

	// The bare transport takes no proxy and follows no redirect.
	transport := &http.Transport{ExpectContinueTimeout: time.Hour, DisableKeepAlives: true}

	resp, err := transport.RoundTrip(req)
	if err != nil {
		return fmt.Errorf("asking for a prune: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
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
