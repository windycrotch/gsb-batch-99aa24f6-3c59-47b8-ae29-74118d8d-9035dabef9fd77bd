package service

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGatedListener_BlocksUntilOpen(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })

	gate := newGatedListener(inner)

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := gate.Accept()
		if err == nil {
			accepted <- conn
		} else {
			close(accepted)
		}
	}()

	// While gated, a real connection must NOT be surfaced by Accept.
	conn, err := net.Dial("tcp", inner.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	select {
	case got := <-accepted:
		if got != nil {
			t.Fatal("Accept returned a connection before the gate was opened")
		}
		t.Fatal("Accept exited before the gate was opened")
	case <-time.After(100 * time.Millisecond):
		// Expected: Accept is still blocked.
	}

	// Opening the gate must release the pending Accept promptly.
	gate.Open()
	select {
	case got := <-accepted:
		require.NotNil(t, got, "expected the dialed connection after Open")
		_ = got.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("Accept did not unblock after Open")
	}
}

func TestGatedListener_CloseBeforeOpenReturnsErrClosed(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gate := newGatedListener(inner)

	errCh := make(chan error, 1)
	go func() {
		_, err := gate.Accept()
		errCh <- err
	}()

	require.NoError(t, gate.Close())

	select {
	case err := <-errCh:
		assert.True(t, errors.Is(err, net.ErrClosed), "expected net.ErrClosed, got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Accept did not unblock after Close")
	}

	// Close is idempotent.
	assert.NoError(t, gate.Close())
	// Open after Close is harmless and must not panic.
	gate.Open()
}

func TestGatedListener_OpenIsIdempotent(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })

	gate := newGatedListener(inner)
	gate.Open()
	gate.Open() // must not panic or close the channel twice

	assert.Equal(t, inner.Addr().String(), gate.Addr().String())
}
