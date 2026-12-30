package serve

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"tailscale.com/client/tailscale/apitype"
	"tailscale.com/ipn/ipnstate"
	"tailscale.com/tailcfg"
)

// nodes is a tailnet with the node of each address.
type nodes map[string]tailcfg.StableNodeID

func (n nodes) WhoIs(_ context.Context, addr string) (*apitype.WhoIsResponse, error) {
	id, ok := n[addr]
	if !ok {
		return nil, errors.New("not known")
	}

	return &apitype.WhoIsResponse{Node: &tailcfg.Node{StableID: id}}, nil
}

func (nodes) StatusWithoutPeers(context.Context) (*ipnstate.Status, error) { return nil, nil } //nolint:nilnil // not asked

// stackConn is a connection of tsnet, which has an address until the stack lets
// go of it. That can be after Close.
type stackConn struct {
	net.Conn

	addr      atomic.Pointer[net.TCPAddr]
	closed    atomic.Bool
	halfClose atomic.Bool
}

func (c *stackConn) RemoteAddr() net.Addr {
	if a := c.addr.Load(); a != nil {
		return a
	}

	return nil
}

func (c *stackConn) Close() error {
	c.closed.Store(true)

	return nil
}

func (c *stackConn) CloseWrite() error {
	c.halfClose.Store(true)

	return nil
}

type queue chan net.Conn

func (q queue) Accept() (net.Conn, error) {
	select {
	case c := <-q:
		return c, nil
	default:
		return nil, io.EOF
	}
}

func (queue) Close() error   { return nil }
func (queue) Addr() net.Addr { return nil }

func TestLimits(t *testing.T) {
	s := newSite(t, "disk")
	one, two := "100.64.0.1:1", "100.64.0.2:1"

	// The two have the same addresses and the same ids.
	tailnets := map[string]nodes{
		"n": {one: "id1", "[fd7a::1]:1": "id1", two: "id2", "100.64.0.3:1": "id3"},
		"m": {one: "id1", two: "id2"},
	}

	// dial returns both ends, and nil for the accepted one if it is refused.
	dial := func(tailnet, addr string) (*stackConn, net.Conn) {
		c := &stackConn{}
		if addr != "" {
			c.addr.Store(net.TCPAddrFromAddrPort(netip.MustParseAddrPort(addr)))
		}

		q := make(queue, 1)
		q <- c

		got, err := s.limit(q, tailnet, tailnets[tailnet]).Accept()
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			require.True(t, c.closed.Load())

			return c, nil
		}

		require.False(t, c.closed.Load())

		return c, got
	}

	refused := func(tailnet, addr, reason string) {
		t.Helper()

		count := s.metrics.rejects.WithLabelValues(tailnet, reason)
		before := testutil.ToFloat64(count)
		_, got := dial(tailnet, addr)
		require.Nil(t, got)
		require.InDelta(t, before+1, testutil.ToFloat64(count), 0)
	}

	type end struct {
		stack    *stackConn
		accepted net.Conn
	}

	fill := func(tailnet, addr string, n int) []end {
		t.Helper()

		var ends []end

		for range n {
			c, got := dial(tailnet, addr)
			require.NotNil(t, got)

			ends = append(ends, end{c, got})
		}

		return ends
	}

	synctest.Test(t, func(t *testing.T) {
		first := fill("n", one, maxClientConns)
		refused("n", one, "client_connections")
		refused("n", "[fd7a::1]:1", "client_connections")

		// Another node with the same address.
		second := fill("m", one, maxClientConns)
		refused("m", one, "client_connections")

		rest := fill("n", two, maxConns-2*maxClientConns)
		refused("n", "100.64.0.3:1", "connections")
		refused("m", two, "connections")

		// Closed is not enough while the client has not fetched everything.
		first[0].accepted.Close()
		<-time.After(time.Hour)
		refused("n", one, "client_connections")
		first[0].stack.addr.Store(nil)
		<-time.After(time.Second)

		first = append(first[1:], fill("n", one, 1)...)
		refused("n", one, "client_connections")

		// A client that closes one gets another within a few round trips.
		first[0].accepted.Close()
		<-time.After(5 * time.Millisecond)
		first[0].stack.addr.Store(nil)
		<-time.After(5 * time.Millisecond)

		first = append(first[1:], fill("n", one, 1)...)

		for _, e := range append(append(first, second...), rest...) {
			e.stack.addr.Store(nil)
			e.accepted.Close()
			e.accepted.Close()
		}

		<-time.After(time.Second)
		synctest.Wait()
		require.Zero(t, s.limits.total)
		require.Empty(t, s.limits.clients)

		// The handler tells these that nobody knows them. They too have a limit.
		unknown := append(fill("n", "100.64.0.9:1", 1), fill("n", "", maxClientConns-1)...)
		refused("n", "100.64.0.8:1", "client_connections")

		for _, e := range unknown {
			e.stack.addr.Store(nil)
			e.accepted.Close()
		}
	})

	c, got := dial("n", one)
	require.NoError(t, got.(interface{ CloseWrite() error }).CloseWrite())
	require.True(t, c.halfClose.Load())
}
