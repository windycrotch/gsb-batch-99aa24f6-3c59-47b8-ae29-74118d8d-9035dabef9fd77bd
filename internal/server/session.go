// session.go implements tenant session generations, the bounded data-channel
// queue lifecycle and process-wide connection tracking.
//
// A tenant (subdomain) can go through several registration generations:
// every control connection that successfully registers a subdomain owns a new
// *sessionLife and a fresh quota queue. When the control connection ends —
// either by an explicit close (active disconnect) or by the heartbeat/read
// idle deadline (timeout) — convergeSession retires that generation through
// the single convergence path:
//
//  1. the generation is marked closed and its done channel is closed, which
//     unblocks public visitors already waiting for a data channel (they fail
//     fast instead of waiting out the 5s queue timeout);
//  2. every data channel still parked in the queue (queued but never taken by
//     a visitor) is closed;
//  3. the subdomain is removed from the routing table only if this generation
//     is still the current one, so a fast reconnect that already installed a
//     newer generation can never be wiped by the old generation's teardown.
//
// Data channels that a visitor has already leased (received from the queue)
// are no longer in the queue and are therefore never touched by retirement:
// quota reclamation must not tear down a channel that is actively forwarding.

package server

import (
	"bufio"
	"net"
	"sync"
	"time"
)

// keepAlivePeriod is the TCP keep-alive interval applied to every accepted
// connection. It lets the OS detect half-open peers (e.g. a laptop that
// slept without sending FIN) independently of the application heartbeat.
const keepAlivePeriod = 15 * time.Second

// sessionLife coordinates the lifecycle of one registration generation.
// A zero value is not usable; construct with newSessionLife.
type sessionLife struct {
	generation uint64

	// done is closed once the generation has been retired. Public requests
	// waiting on the queue select on it to fail fast.
	done chan struct{}

	once sync.Once

	// mu guards closed and serializes queue parking with retirement so that
	// no connection can be enqueued after the queue has been drained.
	mu     sync.Mutex
	closed bool
}

func newSessionLife(generation uint64) *sessionLife {
	return &sessionLife{
		generation: generation,
		done:       make(chan struct{}),
	}
}

// isClosed reports whether retirement has started for this generation.
func (l *sessionLife) isClosed() bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// Done returns a channel that is closed when the generation is retired.
func (l *sessionLife) Done() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.done
}

// park enqueues c as a parked data channel for the generation. It returns
// true when the channel was accepted into the queue. When the generation is
// retiring or the quota queue is full, c is closed and false is returned.
//
// The send happens while holding l.mu; retire flips closed under the same
// lock before draining, which makes park/retire mutually exclusive and
// guarantees the drain observes every accepted connection.
func (l *sessionLife) park(queue chan net.Conn, c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		_ = c.Close()
		return false
	}

	select {
	case queue <- c:
		return true
	default:
		// Quota (defaultDataConnBuffer=10) already has ten waiting channels.
		_ = c.Close()
		return false
	}
}

// markEnded marks the generation dead and closes done. It is called at the
// earliest possible point — as soon as the control read loop observes a
// closed/timed-out connection — so a reconnect racing the handler's deferred
// convergence sees the generation as retired.
func (l *sessionLife) markEnded() {
	l.once.Do(func() {
		l.mu.Lock()
		l.closed = true
		close(l.done)
		l.mu.Unlock()
	})
}

// retire marks the generation dead and closes every connection still waiting
// in queue. It is idempotent and safe for concurrent callers (the control
// handler's deferred convergence and a superseding re-registration may both
// call it). Connections already leased to a visitor were removed from the
// channel by a receive and are never closed here.
func (l *sessionLife) retire(queue chan net.Conn) {
	l.markEnded()

	// Drain the queue. Concurrent drains are safe because a channel receive
	// delivers each connection to exactly one caller. Parkers after the
	// closed flip reject their own connection instead of enqueuing it.
	for {
		select {
		case c := <-queue:
			_ = c.Close()
		default:
			return
		}
	}
}

// connTracker keeps the set of every established connection accepted by the
// server so Stop can close listeners and clean up in-flight connections.
type connTracker struct {
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func newConnTracker() *connTracker {
	return &connTracker{conns: make(map[net.Conn]struct{})}
}

// track wraps c so that closing it removes it from the tracker and enables
// TCP keep-alive on raw TCP connections.
func (t *connTracker) track(c net.Conn) net.Conn {
	if t == nil {
		return c
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(keepAlivePeriod)
	}
	wc := &trackedConn{Conn: c, tracker: t}
	t.mu.Lock()
	t.conns[wc] = struct{}{}
	t.mu.Unlock()
	return wc
}

func (t *connTracker) untrack(c net.Conn) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

// closeAll closes every tracked connection. It is used during graceful
// shutdown to unblock control reads, parked data channels and active
// bidirectional streams.
func (t *connTracker) closeAll() {
	if t == nil {
		return
	}
	t.mu.Lock()
	conns := make([]net.Conn, 0, len(t.conns))
	for c := range t.conns {
		conns = append(conns, c)
	}
	t.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

// trackedConn is a net.Conn that unregisters itself from the tracker on close.
type trackedConn struct {
	net.Conn
	tracker   *connTracker
	closeOnce sync.Once
	closeErr  error
}

func (c *trackedConn) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.Conn.Close()
		c.tracker.untrack(c)
	})
	return c.closeErr
}

// trackedListener wraps a net.Listener so every accepted connection is
// registered with the tracker.
type trackedListener struct {
	net.Listener
	tracker *connTracker
}

func (l *trackedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.tracker.track(c), nil
}

// bufferedConn wraps a connection whose handshake was read through a
// bufio.Reader. All subsequent reads go through that buffer so bytes that
// arrived together with the line-delimited handshake are never lost or
// mistaken for proxied stream data. Writes, deadlines and closing are
// delegated to the underlying connection.
type bufferedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.br.Read(p)
}
