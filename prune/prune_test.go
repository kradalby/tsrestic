package prune

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

// call asks a server that reads one request, sends answer and then waits for the
// client to hang up. It returns all that came after the header.
func call(t *testing.T, answer string) (sent string, err error) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	rest := make(chan string, 1)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// A client that keeps the connection has said all by then.
		conn.SetReadDeadline(time.Now().Add(10 * time.Second))

		r := bufio.NewReader(conn)

		req, err := http.ReadRequest(r)
		if err != nil {
			rest <- err.Error()

			return
		}

		io.WriteString(conn, answer)

		after, _ := io.ReadAll(r)
		rest <- req.Header.Get("Expect") + string(after)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	err = Ask(ctx, "http://"+ln.Addr().String()+"/disk/web", []byte("geheim"), io.Discard)

	select {
	case sent = <-rest:
	case <-time.After(20 * time.Second):
		require.Fail(t, "the server saw no request")
	}

	return sent, err
}

// TestRefusedKeepsPassword: a server that does not ask for the password never
// gets it.
func TestRefusedKeepsPassword(t *testing.T) {
	for _, header := range []string{"Connection: close\r\n", ""} {
		sent, err := call(t, "HTTP/1.1 403 Forbidden\r\nContent-Length: 3\r\n"+header+"\r\nno\n")
		require.ErrorIs(t, err, ErrRefused)
		require.ErrorContains(t, err, "403 Forbidden: no")
		require.Equal(t, "100-continue", sent, header)
	}
}

// TestConsent: net/http asks for the body after a time without any consent, too.
func TestConsent(t *testing.T) {
	var given atomic.Bool

	body := consented{strings.NewReader("geheim"), &given}
	got, err := io.ReadAll(body)
	require.ErrorIs(t, err, ErrSilent)
	require.Empty(t, got)

	given.Store(true)

	got, err = io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, "geheim", string(got))
}

// TestRefusalStalls: the text of a refusal may never come.
func TestRefusalStalls(t *testing.T) {
	setAcceptTimeForTesting(t, time.Second)

	for answer, want := range map[string]string{
		"502 Bad Gateway\r\nContent-Length: 3\r\n\r\nno":                         "502 Bad Gateway: no",
		"101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\nno": "101 Switching Protocols",
	} {
		start := time.Now()
		sent, err := call(t, "HTTP/1.1 "+answer)
		require.Less(t, time.Since(start), 8*time.Second, "the server hung up first")
		require.ErrorIs(t, err, ErrRefused)
		require.ErrorContains(t, err, want)
		require.Equal(t, "100-continue", sent)
	}
}

func setAcceptTimeForTesting(t *testing.T, d time.Duration) {
	t.Helper()

	before := acceptTime
	acceptTime = d

	t.Cleanup(func() { acceptTime = before })
}

func TestSilence(t *testing.T) {
	setAcceptTimeForTesting(t, time.Second)

	sent, err := call(t, "")
	require.ErrorIs(t, err, ErrSilent)
	require.Equal(t, "100-continue", sent)

	// Nothing answers here, so TLS never starts.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	require.ErrorIs(t, Ask(ctx, "https://"+ln.Addr().String()+"/disk/web", []byte("geheim"), io.Discard), ErrSilent)

	require.NoError(t, ln.(*net.TCPListener).SetDeadline(time.Now().Add(10*time.Second)))

	conn, err := ln.Accept()
	require.NoError(t, err, "the client never came")
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(10 * time.Second))

	_, err = io.Copy(io.Discard, conn)
	require.NoError(t, err, "the client does not hang up")

	// A run takes as long as it takes.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		<-time.After(2 * acceptTime)
		io.WriteString(w, Done+"\n")
	}))
	t.Cleanup(srv.Close)

	require.NoError(t, Ask(t.Context(), srv.URL+"/disk/web", []byte("geheim"), io.Discard))
}

// TestHTTP1: what holds the password back is made for that version.
func TestHTTP1(t *testing.T) {
	offered := make(chan []string, 1)
	srv := httptest.NewUnstartedServer(nil)
	srv.TLS = &tls.Config{GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		offered <- hello.SupportedProtos

		return nil, errors.New("seen enough")
	}}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	require.Error(t, Ask(t.Context(), srv.URL+"/disk/web", []byte("geheim"), io.Discard))
	require.NotContains(t, <-offered, "h2")
}

func TestPassword(t *testing.T) {
	var conns atomic.Int64

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, Done+"\n")
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	for _, password := range []string{"", " \n", strings.Repeat("x", MaxPassword+1)} {
		require.ErrorIs(t, Ask(t.Context(), srv.URL+"/disk/web", []byte(password), io.Discard), ErrPassword)
	}

	require.Zero(t, conns.Load())
	require.NoError(t, Ask(t.Context(), srv.URL+"/disk/web", bytes.Repeat([]byte("x"), MaxPassword), io.Discard))
	require.EqualValues(t, 1, conns.Load())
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
