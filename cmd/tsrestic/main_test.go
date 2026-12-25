package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kradalby/tsrestic/prune"
)

// mainEnv makes the test binary the program itself.
const mainEnv = "TSRESTIC_TEST_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(mainEnv) != "" {
		main()
		os.Exit(0)
	}

	os.Exit(m.Run())
}

// TestPruneExit: a systemd unit of a client goes by the exit code.
func TestPruneExit(t *testing.T) {
	password := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(password, []byte("geheim"), 0o600))

	const url = "URL"

	// More than a password may be, from something that never ends.
	endless, in, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { endless.Close(); in.Close() })

	_, err = in.Write(bytes.Repeat([]byte("x"), prune.MaxPassword+1))
	require.NoError(t, err)

	const stalls = "stalls"

	for name, tt := range map[string]struct {
		answer string
		args   []string
		code   int
		asked  int64
		says   string
	}{
		"stalls":          {stalls, []string{"--timeout", "3s", "--password-file", password, url}, 1, 1, context.DeadlineExceeded.Error()},
		"endless":         {prune.Done + "\n", []string{"--password-file", "/dev/stdin", url}, 1, 0, prune.ErrPassword.Error()},
		"done":            {prune.Done + "\n", []string{"--password-file", password, url}, 0, 1, prune.Done},
		"failed":          {"no\n", []string{"--password-file", password, url}, 1, 1, prune.ErrFailed.Error()},
		"no password":     {prune.Done + "\n", []string{url}, 1, 0, errPruneArgs.Error()},
		"no such file":    {prune.Done + "\n", []string{"--password-file", password + "x", url}, 1, 0, "no such file"},
		"no repository":   {prune.Done + "\n", []string{"--password-file", password}, 1, 0, errPruneArgs.Error()},
		"two of them":     {prune.Done + "\n", []string{"--password-file", password, url, url}, 1, 0, errPruneArgs.Error()},
		"rules of client": {prune.Done + "\n", []string{"--password-file", password, url, "--keep-daily=1"}, 1, 0, errPruneArgs.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			var asked atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				asked.Add(1)

				if tt.answer == stalls {
					<-r.Context().Done()
				}

				io.WriteString(w, tt.answer)
			}))
			t.Cleanup(srv.Close)

			args := []string{"prune"}
			for _, arg := range tt.args {
				args = append(args, strings.Replace(arg, url, srv.URL+"/disk/web", 1))
			}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			cmd := exec.CommandContext(ctx, os.Args[0], args...)
			cmd.Stdin = endless
			cmd.Env = append(os.Environ(), mainEnv+"=1")
			out, err := cmd.CombinedOutput()
			t.Logf("%v\n%s", err, out)
			require.Equal(t, tt.code, cmd.ProcessState.ExitCode())
			require.Equal(t, tt.asked, asked.Load())
			require.Contains(t, string(out), tt.says)
			require.NotContains(t, string(out), "geheim")
		})
	}
}

// TestNobodyReads: the command ends in time, though its output is stuck.
func TestNobodyReads(t *testing.T) {
	password := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(password, []byte("geheim"), 0o600))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)

		// Until the client hangs up, because a pipe may hold any amount.
		for {
			if _, err := io.WriteString(w, strings.Repeat("a line\n", 1000)); err != nil {
				return
			}

			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { r.Close(); w.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, os.Args[0], "prune", "--timeout", "3s", "--password-file", password, srv.URL+"/disk/web")
	cmd.Env = append(os.Environ(), mainEnv+"=1")
	cmd.Stdout, cmd.Stderr = w, w
	require.Error(t, cmd.Run())
	require.Equal(t, 1, cmd.ProcessState.ExitCode())
	require.NoError(t, w.Close())

	out, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Contains(t, string(out), "a line\n")
	require.NotContains(t, string(out), context.DeadlineExceeded.Error(), "there was room left")
}
