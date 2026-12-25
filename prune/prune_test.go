package prune

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAsk: only an answer that ends well with the last line of a good run is a
// success.
func TestAsk(t *testing.T) {
	for name, tt := range map[string]struct {
		code int
		text string
		cut  bool
		want error
	}{
		"done":                   {200, "a line\n" + Done + "\n", false, nil},
		"failed":                 {200, "a line\ntsrestic: prune failed\n", false, ErrFailed},
		"empty":                  {200, "", false, ErrFailed},
		"more after the end":     {200, Done + "\nmore\n", false, ErrFailed},
		"half of the last line":  {200, "a line\n" + Done, false, ErrFailed},
		"in another line":        {200, "a " + Done + "\n", false, ErrFailed},
		"cut off":                {200, "a line\n", true, ErrCutOff},
		"cut off after the last": {200, Done + "\n", true, ErrCutOff},
		"refused":                {403, Done + "\n", false, ErrRefused},
		"moved":                  {307, Done + "\n", false, ErrRefused},
	} {
		t.Run(name, func(t *testing.T) {
			var calls []string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				calls = append(calls, r.Method+" "+r.RequestURI+" "+string(body))

				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tt.code)
				io.WriteString(w, tt.text)

				if tt.cut {
					http.NewResponseController(w).Flush()
					panic(http.ErrAbortHandler)
				}
			}))
			t.Cleanup(srv.Close)

			var out bytes.Buffer

			err := Ask(t.Context(), srv.URL+"/disk/web", []byte("geheim"), &out)
			require.ErrorIs(t, err, tt.want)
			require.Equal(t, []string{"POST /disk/web/?prune=true geheim"}, calls)

			if tt.code == 200 {
				require.Equal(t, tt.text, out.String())
			}
		})
	}
}

// TestRefusedKeepsPassword: a server that does not ask for the password never
// gets it.
func TestRefusedKeepsPassword(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	sent := make(chan string, 1)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		r := bufio.NewReader(conn)

		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}

		io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 3\r\nConnection: close\r\n\r\nno\n")

		// All until the client hangs up.
		rest, _ := io.ReadAll(r)
		sent <- req.Header.Get("Expect") + string(rest)
	}()

	err = Ask(t.Context(), "http://"+ln.Addr().String()+"/disk/web", []byte("geheim"), io.Discard)
	require.ErrorIs(t, err, ErrRefused)
	require.ErrorContains(t, err, "403 Forbidden: no")
	require.Equal(t, "100-continue", <-sent)
}

func TestURL(t *testing.T) {
	for _, repo := range []string{
		"", "restic/disk/web", "/disk/web", "rest:https://restic/disk/web", "ftp://restic/disk/web", "https:///disk/web",
		"https://user:geheim@restic/disk/web", "https://restic/disk/web?prune=true", "https://restic/disk/web#x", "https://geheim:x y/",
	} {
		err := Ask(t.Context(), repo, nil, io.Discard)
		require.ErrorIs(t, err, ErrURL, repo)
		require.NotContains(t, err.Error(), "geheim", repo)
	}
}
