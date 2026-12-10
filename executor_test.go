package responder

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExecutorDeduplicatesDeliveryID(t *testing.T) {
	t.Parallel()

	var runs atomic.Int32

	done := make(chan struct{})

	exec := NewExecutor(time.Second, func(_ context.Context, _, _ string, _ []byte) {
		runs.Add(1)
		close(done)
	})

	assert.Equal(t, Dispatched, exec.Dispatch("push", "delivery-1", nil))
	// concurrent + sequential duplicates must not re-run the handlers
	assert.Equal(t, Duplicate, exec.Dispatch("push", "delivery-1", nil))
	assert.Equal(t, Duplicate, exec.Dispatch("push", "delivery-1", nil))

	<-done
	exec.Shutdown()

	assert.Equal(t, int32(1), runs.Load())
	assert.Equal(t, Duplicate, exec.Dispatch("push", "delivery-1", nil))
}

func TestExecutorDistinctIDsRunConcurrently(t *testing.T) {
	t.Parallel()

	const deliveries = 200

	var runs atomic.Int32

	release := make(chan struct{})
	allStarted := make(chan struct{})

	var started sync.WaitGroup

	started.Add(deliveries)

	exec := NewExecutor(10*time.Second, func(_ context.Context, _, _ string, _ []byte) {
		runs.Add(1)
		started.Done()
		<-release
	})

	go func() {
		started.Wait()
		close(allStarted)
	}()

	start := time.Now()

	for i := range deliveries {
		id := fmt.Sprintf("delivery-%d", i)
		require.Equal(t, Dispatched, exec.Dispatch("push", id, nil), "delivery %s", id)
	}

	// all 200 handlers must be running concurrently (none serialized behind
	// another) - if they were serialized this would block until release
	select {
	case <-allStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handlers did not run concurrently")
	}

	close(release)
	exec.Shutdown()

	assert.Equal(t, int32(deliveries), runs.Load())
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestExecutorEmptyDeliveryIDAlwaysRuns(t *testing.T) {
	t.Parallel()

	var runs atomic.Int32

	exec := NewExecutor(time.Second, func(_ context.Context, _, _ string, _ []byte) {
		runs.Add(1)
	})

	assert.Equal(t, Dispatched, exec.Dispatch("push", "", nil))
	assert.Equal(t, Dispatched, exec.Dispatch("push", "", nil))

	exec.Shutdown()
	assert.Equal(t, int32(2), runs.Load())
}

func TestExecutorRejectsAfterShutdown(t *testing.T) {
	t.Parallel()

	exec := NewExecutor(time.Second, func(_ context.Context, _, _ string, _ []byte) {})
	exec.Shutdown()

	assert.Equal(t, Rejected, exec.Dispatch("push", "delivery-1", nil))
}

func TestExecutorShutdownWaitsForInflight(t *testing.T) {
	t.Parallel()

	finish := make(chan struct{})
	inflight := make(chan struct{})

	exec := NewExecutor(10*time.Second, func(_ context.Context, _, _ string, _ []byte) {
		close(inflight)
		<-finish
	})

	require.Equal(t, Dispatched, exec.Dispatch("push", "delivery-1", nil))
	<-inflight

	shutdownDone := make(chan struct{})

	go func() {
		exec.Shutdown()
		close(shutdownDone)
	}()

	// shutdown must block while the delivery is still running
	select {
	case <-shutdownDone:
		t.Fatal("Shutdown returned while a delivery was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(finish)

	select {
	case <-shutdownDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after in-flight delivery completed")
	}
}

func TestExecutorShutdownTimeoutTerminatesInflight(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	cancelled := make(chan struct{})

	exec := NewExecutor(100*time.Millisecond, func(ctx context.Context, _, _ string, _ []byte) {
		close(started)
		<-ctx.Done() // simulates a command killed by context cancellation
		close(cancelled)
	})

	require.Equal(t, Dispatched, exec.Dispatch("push", "delivery-1", nil))
	<-started

	start := time.Now()

	exec.Shutdown()

	elapsed := time.Since(start)

	// the handler's context must have been cancelled after the timeout
	select {
	case <-cancelled:
	default:
		t.Fatal("in-flight delivery context was not cancelled on timeout")
	}

	assert.GreaterOrEqual(t, elapsed, 100*time.Millisecond)
	assert.Less(t, elapsed, 5*time.Second)
}
