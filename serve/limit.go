package serve

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/kradalby/kra/tsauth"
	"tailscale.com/tailcfg"
)

const (
	// maxConns is for all tailnets together. tsnet buffers up to 8 MiB for the
	// server to read and 6 MiB for the client to fetch on each connection, and
	// all of it must fit in the memory of the service: nix/module.nix.
	maxConns = 32
	// maxClientConns leaves most of them to others, whatever one client does. A
	// restic uses six, and a machine may run one for each store.
	maxClientConns = 12
)

// limits counts the connections of all tailnets.
type limits struct {
	mu      sync.Mutex
	total   int
	clients map[client]int
}

// client is a node, and not its address, which another tailnet can have too. The
// ones that cannot be looked up have no id, and count as one.
type client struct {
	tailnet string
	id      tailcfg.StableNodeID
}

func (l *limits) enter(c client) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	switch {
	case l.clients[c] >= maxClientConns:
		return nil, errClientConns
	case l.total >= maxConns:
		return nil, errConns
	}

	l.total++
	l.clients[c]++

	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()

		l.total--
		if l.clients[c]--; l.clients[c] == 0 {
			delete(l.clients, c)
		}
	}, nil
}

// limited is a listener that hangs up on whoever has too many connections. It
// does so before anyone reads, because that is what makes the buffers grow.
type limited struct {
	net.Listener

	name    string
	tailnet tsauth.Tailnet
	limits  *limits
	metrics *metrics
	log     *slog.Logger
}

func (s *Server) limit(ln net.Listener, name string, tailnet tsauth.Tailnet) net.Listener {
	return &limited{ln, name, tailnet, &s.limits, s.metrics, s.log.With("tailnet", name)}
}

func (l *limited) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}

		// Missing if the client is gone already.
		remote := conn.RemoteAddr()

		leave, err := l.limits.enter(l.who(remote))
		if err == nil {
			return &limitedConn{Conn: conn, leave: leave}, nil
		}

		conn.Close()
		l.metrics.rejects.WithLabelValues(l.name, asRefusal(err).reason).Inc()
		l.log.Warn("refused", "remote", remote, "err", err)
	}
}

// who says whose address it is. That the caller is known is for the handler to
// check, which can answer.
func (l *limited) who(remote net.Addr) client {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := client{tailnet: l.name}

	if remote == nil {
		return c
	}

	if who, err := l.tailnet.WhoIs(ctx, remote.String()); err == nil && who != nil && who.Node != nil {
		c.id = who.Node.StableID
	}

	return c
}

type limitedConn struct {
	net.Conn

	leave  func()
	closed sync.Once
}

// Close gives the place back only when tsnet has let go of the connection. Until
// then it keeps what the client has not fetched, and a client that stays there and
// fetches nothing decides for how long.
func (c *limitedConn) Close() error {
	err := c.Conn.Close()

	c.closed.Do(func() {
		go func() {
			defer c.leave()

			// This is the only sign of it. Most go within a round trip, and their
			// client may want the place for its next connection by then.
			for wait := time.Millisecond; c.RemoteAddr() != nil; wait = min(2*wait, 100*time.Millisecond) {
				<-time.After(wait)
			}
		}()
	})

	return err
}

// CloseWrite is how net/http lets a client read the answer to an upload that it
// refused.
func (c *limitedConn) CloseWrite() error {
	if w, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return w.CloseWrite()
	}

	return errors.ErrUnsupported
}
