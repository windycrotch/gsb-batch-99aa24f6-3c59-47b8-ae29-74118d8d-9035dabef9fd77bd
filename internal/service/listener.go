package service

import (
	"errors"
	"net"
	"sync"
)

// gatedListener wraps a net.Listener and defers Accept until Open is called.
//
// A hot reload prepares a replacement service (tsnet node, listener, HTTP
// server) before it is published in the registry. While preparation is in
// flight the gate is closed: Accept blocks instead of handing connections to
// an http.Server whose handler might still be rolled back. Once the service
// is committed, Open unblocks every pending Accept and the new instance
// serves traffic atomically with its new configuration.
//
// Close always wins: a closed gate returns net.ErrClosed so an http.Server
// that never got committed still shuts down cleanly.
type gatedListener struct {
	inner net.Listener

	openOnce  sync.Once
	opened    chan struct{}
	closeOnce sync.Once
	done      chan struct{}
}

// newGatedListener wraps inner in a listener whose Accept blocks until Open.
func newGatedListener(inner net.Listener) *gatedListener {
	return &gatedListener{
		inner:  inner,
		opened: make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// Open releases the gate; subsequent and already-blocked Accept calls proceed
// to the underlying listener. Idempotent.
func (g *gatedListener) Open() {
	g.openOnce.Do(func() {
		close(g.opened)
	})
}

// Accept blocks until the gate is opened, then delegates to the wrapped
// listener. If the listener is closed before (or instead of) being opened it
// returns net.ErrClosed.
func (g *gatedListener) Accept() (net.Conn, error) {
	select {
	case <-g.opened:
	case <-g.done:
		return nil, net.ErrClosed
	}
	return g.inner.Accept()
}

// Close closes the wrapped listener and wakes every blocked Accept with
// net.ErrClosed. Idempotent.
func (g *gatedListener) Close() error {
	g.closeOnce.Do(func() {
		close(g.done)
	})
	err := g.inner.Close()
	if err != nil && errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// Addr delegates to the wrapped listener.
func (g *gatedListener) Addr() net.Addr {
	return g.inner.Addr()
}
