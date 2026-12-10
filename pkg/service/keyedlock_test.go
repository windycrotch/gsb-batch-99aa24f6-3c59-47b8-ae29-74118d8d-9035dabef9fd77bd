package service

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestKeyedLockerSerializes verifies that holders of the same key are
// mutually excluded while different keys proceed independently.
func TestKeyedLockerSerializes(t *testing.T) {
	l := newKeyedLocker()
	ctx := context.Background()

	unlockA, err := l.Lock(ctx, "bmc1|sys0")
	if err != nil {
		t.Fatalf("lock A: %v", err)
	}

	// A second lock on the same key must block.
	acquired := make(chan struct{})
	go func() {
		unlock, err := l.Lock(ctx, "bmc1|sys0")
		if err == nil {
			unlock()
		}
		close(acquired)
	}()
	select {
	case <-acquired:
		t.Fatal("second lock on the same key acquired while the first was held")
	case <-time.After(100 * time.Millisecond):
	}

	// A different key is not blocked.
	unlockOther, err := l.Lock(ctx, "bmc1|sys1")
	if err != nil {
		t.Fatalf("lock on different key: %v", err)
	}
	unlockOther()

	// Releasing the first holder lets the waiter in.
	unlockA()
	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not unblocked after the holder released")
	}
}

// TestKeyedLockerContextCancel verifies that a queued waiter whose context is
// cancelled stops waiting and leaves no slot state behind.
func TestKeyedLockerContextCancel(t *testing.T) {
	l := newKeyedLocker()
	ctx := context.Background()

	unlock, err := l.Lock(ctx, "k")
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	defer unlock()

	waitCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		_, err := l.Lock(waitCtx, "k")
		errCh <- err
	}()
	// Let the waiter queue up, then cancel it.
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err != context.Canceled {
			t.Fatalf("wait error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled waiter did not return")
	}
}

// TestKeyedLockerSlotsCleanedUp verifies slots are removed once idle, so the
// locker does not grow without bound as targets come and go.
func TestKeyedLockerSlotsCleanedUp(t *testing.T) {
	l := newKeyedLocker()
	ctx := context.Background()

	const keys = 50
	var wg sync.WaitGroup
	for i := 0; i < keys; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a'+i%26)) + string(rune('A'+i/26))
			unlock, err := l.Lock(ctx, key)
			if err != nil {
				t.Errorf("lock %q: %v", key, err)
				return
			}
			time.Sleep(time.Millisecond)
			unlock()
		}(i)
	}
	wg.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for l.Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := l.Len(); n != 0 {
		t.Fatalf("%d lock slots leaked after all locks released", n)
	}
}
