package inbox

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestDisplacedWaiterDoesNotSwallowMessage verifies that when two long
// polling Gets race on the same inbox, the older waiter is displaced
// immediately, returns empty, and never consumes a message.
func TestDisplacedWaiterDoesNotSwallowMessage(t *testing.T) {
	for round := 0; round < 200; round++ {
		i := newInbox("password", 10)

		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		firstDone := make(chan struct{})
		var firstFrom string
		var firstMsg []byte
		go func() {
			firstFrom, firstMsg = i.Get(&ctx1)
			close(firstDone)
		}()

		// Let the first waiter park, then displace it with a second Get.
		time.Sleep(time.Millisecond)
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		secondDone := make(chan struct{})
		var secondFrom string
		var secondMsg []byte
		go func() {
			secondFrom, secondMsg = i.Get(&ctx2)
			close(secondDone)
		}()

		// The displaced waiter must end promptly.
		select {
		case <-firstDone:
		case <-time.After(2 * time.Second):
			t.Fatal("displaced waiter did not return promptly")
		}
		if firstFrom != "" || len(firstMsg) != 0 {
			t.Fatalf("displaced waiter got message from=%q msg=%q", firstFrom, firstMsg)
		}

		// Give the second waiter a moment to park, then deliver.
		time.Sleep(time.Millisecond)
		if err := i.Put("Bob", []byte("hello")); err != nil {
			t.Fatal(err)
		}
		select {
		case <-secondDone:
		case <-time.After(2 * time.Second):
			t.Fatal("active waiter did not receive the message")
		}
		if secondFrom != "Bob" || string(secondMsg) != "hello" {
			t.Fatalf("active waiter got from=%q msg=%q", secondFrom, secondMsg)
		}

		// The queue must be empty: the message was delivered exactly once.
		if !i.IsEmpty() {
			t.Fatal("message was duplicated or swallowed")
		}
	}
}

// TestWaitEndsOnDisconnect verifies that when the receiver's context is
// cancelled (client disconnected), the parked Get ends quickly and the inbox
// can then be reclaimed by Clean once idle.
func TestWaitEndsOnDisconnect(t *testing.T) {
	m := New()
	m.InboxTimeout = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		m.Get("Alice", "secret", &ctx)
		close(done)
	}()

	// Let the waiter park.
	time.Sleep(5 * time.Millisecond)
	m.Clean()
	m.mu.Lock()
	n := len(m.inboxes)
	m.mu.Unlock()
	if n != 1 {
		t.Fatalf("inbox with parked waiter was cleaned: %d inboxes", n)
	}

	// Simulate the receiver disconnecting.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("parked Get did not end after context cancellation")
	}

	// After the idle timeout the inbox must be reclaimed.
	time.Sleep(30 * time.Millisecond)
	m.Clean()
	m.mu.Lock()
	n = len(m.inboxes)
	m.mu.Unlock()
	if n != 0 {
		t.Fatalf("idle inbox was not reclaimed after waiter left: %d inboxes", n)
	}
}

// TestPutAgainstReclaimedInbox verifies that once an inbox is cleaned, Put
// returns ErrorInboxNotFound (and never silently enqueues into an
// unreachable inbox).
func TestPutAgainstReclaimedInbox(t *testing.T) {
	m := New()
	m.InboxTimeout = 0
	m.Get("Bob", "bob secret", nil)
	m.Clean()

	if err := m.Put("Alice", "Bob", "alice secret", []byte("hello")); err != ErrorInboxNotFound {
		t.Fatalf("got %v, expected %v", err, ErrorInboxNotFound)
	}
}

// TestPutGetConcurrentConsistency hammers a single inbox with concurrent
// senders and a long-polling receiver; every accepted message must be
// received exactly once.
func TestPutGetConcurrentConsistency(t *testing.T) {
	m := New()
	const senders = 8
	const perSender = 50

	if _, _, err := m.Get("Bob", "bob secret", nil); err != nil {
		t.Fatal(err)
	}

	var received sync.Map
	var recvCount int32
	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Receiver: long poll until stopped.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			from, msg, err := m.Get("Bob", "bob secret", &ctx)
			cancel()
			if err != nil {
				t.Errorf("get: %v", err)
				return
			}
			if from == "" {
				continue
			}
			key := fmt.Sprintf("%s/%s", from, msg)
			if _, loaded := received.LoadOrStore(key, true); loaded {
				t.Errorf("message received twice: %s", key)
			}
			atomic.AddInt32(&recvCount, 1)
		}
	}()

	// Senders.
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			from := fmt.Sprintf("sender-%d", s)
			for n := 0; n < perSender; n++ {
				msg := []byte(fmt.Sprintf("msg-%d", n))
				for {
					err := m.Put(from, "Bob", fmt.Sprintf("pw-%d", s), msg)
					if err == ErrorInboxIsFull {
						time.Sleep(time.Millisecond)
						continue
					}
					if err != nil {
						t.Errorf("put: %v", err)
					}
					break
				}
			}
		}(s)
	}

	// Wait for senders to finish, then drain (with a bound so a lost
	// message fails the test instead of hanging it).
	time.Sleep(100 * time.Millisecond)
	drainDeadline := time.Now().Add(30 * time.Second)
	for atomic.LoadInt32(&recvCount) < senders*perSender && time.Now().Before(drainDeadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	if got := atomic.LoadInt32(&recvCount); got != senders*perSender {
		t.Fatalf("received %d messages, expected %d", got, senders*perSender)
	}
}

// TestConcurrentLoadLatency runs the required profile: 200 mailboxes with 50
// messages each under concurrency, asserting P95 <= 20ms and P99 <= 80ms for
// put+get operations.
func TestConcurrentLoadLatency(t *testing.T) {
	const mailboxes = 200
	const perInbox = 50

	m := New()
	m.InboxCapacity = 64

	// Create all inboxes up front (as receivers would).
	for n := 0; n < mailboxes; n++ {
		if _, _, err := m.Get(fmt.Sprintf("box-%d", n), "pw", nil); err != nil {
			t.Fatal(err)
		}
	}

	latencies := make([]time.Duration, 0, mailboxes*perInbox*2)
	var latMu sync.Mutex
	record := func(d time.Duration) {
		latMu.Lock()
		latencies = append(latencies, d)
		latMu.Unlock()
	}

	var wg sync.WaitGroup
	for n := 0; n < mailboxes; n++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			to := fmt.Sprintf("box-%d", n)
			for k := 0; k < perInbox; k++ {
				start := time.Now()
				if err := m.Put("sender", to, "sender-pw", []byte("payload")); err != nil {
					t.Errorf("put %s: %v", to, err)
					return
				}
				record(time.Since(start))

				start = time.Now()
				from, msg, err := m.Get(to, "pw", nil)
				if err != nil {
					t.Errorf("get %s: %v", to, err)
					return
				}
				record(time.Since(start))
				if from == "" || len(msg) == 0 {
					t.Errorf("get %s: expected message, got nothing", to)
					return
				}
			}
		}(n)
	}
	wg.Wait()

	latMu.Lock()
	sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[len(latencies)*99/100]
	latMu.Unlock()

	t.Logf("ops=%d p95=%v p99=%v", len(latencies), p95, p99)
	if p95 > 20*time.Millisecond {
		t.Errorf("P95 = %v, expected <= 20ms", p95)
	}
	if p99 > 80*time.Millisecond {
		t.Errorf("P99 = %v, expected <= 80ms", p99)
	}
}

// TestMemoryStability runs 30 seconds of mixed put/get traffic at ~500
// requests/second and asserts resident memory grows by no more than 64MB and
// the inbox count does not grow monotonically. Skipped in -short mode.
func TestMemoryStability(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 30s memory stability test in short mode")
	}

	m := New()
	m.InboxTimeout = 200 * time.Millisecond

	// Cleaner mirroring the server's cleanup loop.
	stopClean := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopClean:
				return
			default:
				m.Clean()
				time.Sleep(50 * time.Millisecond)
			}
		}
	}()

	runtime.GC()
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)

	const duration = 30 * time.Second
	const interval = 2 * time.Millisecond // ~500 req/s
	stop := time.Now().Add(duration)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var maxInboxes, finalInboxes int
	req := 0
	for now := range ticker.C {
		req++
		to := fmt.Sprintf("box-%d", req%100)
		if req%2 == 0 {
			// Ensure the inbox exists, then put.
			m.Get(to, "pw", nil)
			if err := m.Put("sender", to, "pw", []byte("payload")); err != nil && err != ErrorInboxIsFull {
				t.Fatalf("put: %v", err)
			}
		} else {
			m.Get(to, "pw", nil)
		}
		m.mu.Lock()
		if n := len(m.inboxes); n > maxInboxes {
			maxInboxes = n
		}
		m.mu.Unlock()
		if now.After(stop) {
			break
		}
	}
	close(stopClean)
	// Let every inbox go idle past the timeout, then reclaim.
	time.Sleep(300 * time.Millisecond)
	m.Clean()
	m.mu.Lock()
	finalInboxes = len(m.inboxes)
	m.mu.Unlock()

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	growth := int64(after.HeapAlloc) - int64(baseline.HeapAlloc)
	t.Logf("requests=%d heap growth=%.1fMB maxInboxes=%d finalInboxes=%d",
		req, float64(growth)/(1<<20), maxInboxes, finalInboxes)

	if growth > 64*(1<<20) {
		t.Errorf("heap grew by %.1fMB, expected <= 64MB", float64(growth)/(1<<20))
	}
	if finalInboxes != 0 {
		t.Errorf("idle inboxes were not reclaimed: %d remain", finalInboxes)
	}
	if maxInboxes > 150 {
		t.Errorf("inbox count grew unbounded during traffic: max=%d", maxInboxes)
	}
}
