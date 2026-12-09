package pool

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestPool_DiscardReturnsSlot(t *testing.T) {
	ln := startMockBackend(t)
	defer ln.Close()

	p := NewPool(PoolConfig{
		Address:         ln.Addr().String(),
		Role:            "replica",
		MaxSize:         3,
		IdleTimeout:     time.Minute,
		CleanupInterval: time.Hour,
		AcquireTimeout:  time.Second,
		HealthTimeout:   time.Second,
	})
	defer p.Close()

	ctx := context.Background()

	// Check out all capacity.
	raw := make([]net.Conn, 0, 3)
	for i := 0; i < 3; i++ {
		c, err := p.Get(ctx)
		if err != nil {
			t.Fatalf("Get #%d: %v", i, err)
		}
		raw = append(raw, c)
	}
	if p.ActiveCount() != 3 {
		t.Fatalf("ActiveCount = %d, want 3", p.ActiveCount())
	}

	// Discard one dirty connection: active drops and a new connection can be
	// acquired immediately (slot freed), proving capacity is not leaked.
	p.Discard(raw[0])
	if p.ActiveCount() != 2 {
		t.Fatalf("ActiveCount after Discard = %d, want 2", p.ActiveCount())
	}
	c4, err := p.Get(ctx)
	if err != nil {
		t.Fatalf("Get after Discard should succeed (slot freed): %v", err)
	}
	p.Put(c4)

	// Return the remaining clean connections.
	p.Put(raw[1])
	p.Put(raw[2])

	eventuallyPool(t, func() bool { return p.ActiveCount() == 0 }, "active count should reach 0")
	if p.IdleCount() < 2 {
		t.Fatalf("expected idle conns after puts, got %d", p.IdleCount())
	}
}

func TestPool_HealthTransitionDrainsIdle(t *testing.T) {
	ln := startMockBackend(t)
	defer ln.Close()

	p := NewPool(PoolConfig{
		Address:         ln.Addr().String(),
		Role:            "replica",
		MaxSize:         5,
		IdleTimeout:     time.Minute,
		CleanupInterval: time.Hour,
	})
	defer p.Close()

	// Wait for pre-warm idle connections.
	eventuallyPool(t, func() bool { return p.IdleCount() > 0 }, "pre-warm did not populate idle")

	// Marking unhealthy must drain idle connections (they may be stale/dead).
	p.SetHealthy(false)
	if p.Healthy() {
		t.Error("pool should be unhealthy")
	}
	eventuallyPool(t, func() bool { return p.IdleCount() == 0 }, "idle conns not drained on unhealthy transition")

	// A successful probe restores health; the transition drains again (no
	// panic with an empty channel).
	if !p.CheckHealth(context.Background()) {
		t.Error("CheckHealth against live mock should succeed")
	}
	if !p.Healthy() {
		t.Error("pool should recover healthy after successful check")
	}
}

func TestPool_BlockingGetHandoff(t *testing.T) {
	ln := startMockBackend(t)
	defer ln.Close()

	p := NewPool(PoolConfig{
		Address:         ln.Addr().String(),
		Role:            "primary",
		MaxSize:         1,
		IdleTimeout:     time.Minute,
		CleanupInterval: time.Hour,
		AcquireTimeout:  2 * time.Second,
	})
	defer p.Close()

	ctx := context.Background()
	c, err := p.Get(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// A second Get blocks until the first conn is returned; Put hands it off
	// directly instead of polling with fixed sleeps.
	done := make(chan struct{})
	var c2 net.Conn
	var getErr error
	go func() {
		c2, getErr = p.Get(ctx)
		close(done)
	}()

	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("second Get should block while the only conn is checked out")
	default:
	}

	p.Put(c)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Get did not wake after Put")
	}
	if getErr != nil {
		t.Fatalf("second Get: %v", getErr)
	}
	p.Put(c2)
}

func eventuallyPool(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cond() {
		t.Fatal(msg)
	}
}
