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
	}{
		"stalls":          {stalls, []string{"--timeout", "1s", "--password-file", password, url}, 1},
		"endless":         {prune.Done + "\n", []string{"--password-file", "/dev/stdin", url}, 1},
		"done":            {prune.Done + "\n", []string{"--password-file", password, url}, 0},
		"failed":          {"no\n", []string{"--password-file", password, url}, 1},
		"no password":     {prune.Done + "\n", []string{url}, 1},
		"no such file":    {prune.Done + "\n", []string{"--password-file", password + "x", url}, 1},
		"no repository":   {prune.Done + "\n", []string{"--password-file", password}, 1},
		"two of them":     {prune.Done + "\n", []string{"--password-file", password, url, url}, 1},
		"rules of client": {prune.Done + "\n", []string{"--password-file", password, url, "--keep-daily=1"}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)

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
			require.NotContains(t, string(out), "geheim")
		})
	}
}
