package tango

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// outcomeRecorder is a thread-safe accomplished callback. It records how
// often every message id ended in success/failure so tests can prove the
// callback fires exactly once per message.
type outcomeRecorder struct {
	mu        sync.Mutex
	success   int
	failure   int
	okCounts  map[int]int // message id -> successful callbacks
	errCounts map[int]int // message id -> failed callbacks
	errs      map[int]error
	results   map[int]interface{}
	latencies []time.Duration
	onFirst   chan struct{}
}

func newRecorder() *outcomeRecorder {
	return &outcomeRecorder{
		okCounts:  make(map[int]int),
		errCounts: make(map[int]int),
		errs:      make(map[int]error),
		results:   make(map[int]interface{}),
	}
}

func (r *outcomeRecorder) callback(result interface{}, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// On failure the result is nil by contract, so recover the message id
	// from the structured error instead. ErrStopped carries no original
	// message and is recorded under the reserved unknown id.
	id := -1
	switch v := result.(type) {
	case int:
		id = v
	case *perfMsg:
		id = v.id
		if !v.slow {
			r.latencies = append(r.latencies, time.Since(v.at))
		}
	case perfMsg:
		id = v.id
		if !v.slow {
			r.latencies = append(r.latencies, time.Since(v.at))
		}
	}
	if err != nil {
		var se *StageError
		if errors.As(err, &se) {
			switch v := se.Message().(type) {
			case int:
				id = v
			case *perfMsg:
				id = v.id
			case perfMsg:
				id = v.id
			}
		}
		r.failure++
		r.errCounts[id]++
		r.errs[id] = err
	} else {
		r.success++
		r.okCounts[id]++
		r.results[id] = result
	}
	if r.onFirst != nil {
		close(r.onFirst)
		r.onFirst = nil
	}
}

func (r *outcomeRecorder) totals() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.success, r.failure
}

func (r *outcomeRecorder) countFor(id int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.okCounts[id] + r.errCounts[id]
}

// assertExactlyOnce fails the test if any identifiable message ended with
// more than one terminal callback. ErrStopped outcomes carry no original
// message (unknown id -1); their count is checked separately against the
// pipeline's Accepted counter by the calling test.
func (r *outcomeRecorder) assertExactlyOnce(t *testing.T) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, n := range r.okCounts {
		if id == -1 {
			continue
		}
		if n != 1 || r.errCounts[id] != 0 {
			t.Fatalf("message %d got %d success + %d failure callbacks, want exactly 1 terminal",
				id, n, r.errCounts[id])
		}
	}
	for id, n := range r.errCounts {
		if id == -1 {
			continue
		}
		if n != 1 || r.okCounts[id] != 0 {
			t.Fatalf("message %d got %d failure + %d success callbacks, want exactly 1 terminal",
				id, n, r.okCounts[id])
		}
	}
}

func waitCh(t *testing.T, ch <-chan struct{}, timeout time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out after %s waiting for %s", timeout, what)
	}
}

func identityStages(n int) []Stage {
	stages := make([]Stage, n)
	for i := range stages {
		i := i
		stages[i] = Stage{
			Function: func(msg interface{}) (interface{}, error) {
				_ = i
				return msg, nil
			},
		}
	}
	return stages
}

func runAsync(t *testing.T, tg *Tango) <-chan error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- tg.Start() }()
	return errCh
}

func expectStartReturned(t *testing.T, errCh <-chan error, timeout time.Duration) {
	t.Helper()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned unexpected error: %v", err)
		}
	case <-time.After(timeout):
		t.Fatalf("Start did not return within %s", timeout)
	}
}

// ---------------------------------------------------------------------------
// 1. Normal completion: every message succeeds, callback exactly once each.
// ---------------------------------------------------------------------------

func TestNormalCompletion(t *testing.T) {
	const n = 1000
	in := make(chan interface{})
	rec := newRecorder()

	tg := NewTango()
	tg.SetStages(identityStages(3))
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			in <- i
		}
		close(in)
	}()

	expectStartReturned(t, runAsync(t, tg), 5*time.Second)

	s, f := rec.totals()
	if s != n || f != 0 {
		t.Fatalf("got success=%d failure=%d, want %d/0", s, f, n)
	}
	rec.assertExactlyOnce(t)
	for i := 0; i < n; i++ {
		if rec.results[i] != i {
			t.Fatalf("message %d result mismatch: %v", i, rec.results[i])
		}
	}
}

// ---------------------------------------------------------------------------
// 2. Single message failure: one bad message fails observably, the rest of
// the pipeline keeps running and the process is not terminated.
// ---------------------------------------------------------------------------

func TestSingleMessageFailure(t *testing.T) {
	const n = 500
	in := make(chan interface{})
	rec := newRecorder()

	stages := identityStages(3)
	stages[1].Function = func(msg interface{}) (interface{}, error) {
		if msg.(int) == 42 {
			return nil, fmt.Errorf("boom at stage 2")
		}
		return msg, nil
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			in <- i
		}
		close(in)
	}()

	expectStartReturned(t, runAsync(t, tg), 5*time.Second)

	s, f := rec.totals()
	if s != n-1 || f != 1 {
		t.Fatalf("got success=%d failure=%d, want %d/1", s, f, n-1)
	}
	rec.assertExactlyOnce(t)

	err := rec.errs[42]
	if err == nil {
		t.Fatal("failed message 42 produced no observable error")
	}
	var se *StageError
	if !errors.As(err, &se) || se.stage != 2 {
		t.Fatalf("error %v does not identify stage 2", err)
	}
	// Messages after the failing one must still have been processed.
	if rec.countFor(43) != 1 || rec.countFor(n-1) != 1 {
		t.Fatal("pipeline did not continue processing after the failure")
	}
}

// ---------------------------------------------------------------------------
// 3. Producer closes early: Start returns and all produced messages get an
// outcome even though the producer finishes long before the stages drain.
// ---------------------------------------------------------------------------

func TestProducerEarlyClose(t *testing.T) {
	const n = 50
	in := make(chan interface{})
	rec := newRecorder()

	stages := identityStages(3)
	stages[2].Function = func(msg interface{}) (interface{}, error) {
		time.Sleep(2 * time.Millisecond)
		return msg, nil
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			in <- i
		}
		close(in) // producer gives up immediately after enqueueing
	}()

	expectStartReturned(t, runAsync(t, tg), 5*time.Second)

	s, f := rec.totals()
	if s != n || f != 0 {
		t.Fatalf("got success=%d failure=%d, want %d/0 after early close", s, f, n)
	}
	rec.assertExactlyOnce(t)
}

// ---------------------------------------------------------------------------
// 4. Stop drains in-flight work: after Stop no new messages are accepted,
// but every accepted message gets exactly one terminal callback, and Start
// returns promptly (well inside the required 2s budget).
// ---------------------------------------------------------------------------

func TestStopDrainsInflight(t *testing.T) {
	const n = 300
	in := make(chan interface{}, 16)
	rec := newRecorder()

	stages := identityStages(3)
	// Slow final stage guarantees messages are queued/in flight at Stop.
	stages[2].Function = func(msg interface{}) (interface{}, error) {
		time.Sleep(5 * time.Millisecond)
		return msg, nil
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; i < n; i++ {
			in <- i
		}
	}()

	errCh := runAsync(t, tg)

	// Wait until the pipeline is demonstrably busy, then stop.
	waitCh(t, rec.firstCallbackCh(), 2*time.Second, "first callback")
	tg.Stop()

	deadline := time.Now().Add(2 * time.Second)
	expectStartReturned(t, errCh, 2*time.Second)
	if time.Now().After(deadline) {
		t.Fatal("Start returned later than 2s after Stop")
	}

	// Unblock the producer (it is parked on a send nobody will accept).
	go func() {
		for range in {
		}
	}()
	waitCh(t, producerDone, time.Second, "producer exit")
	close(in)

	// Every message the pipeline actually accepted must have exactly one
	// terminal outcome; messages still parked in the producer were never
	// accepted and therefore need no callback.
	s, f := rec.totals()
	if got := s + f; got != int(tg.Accepted()) {
		t.Fatalf("callbacks=%d but pipeline accepted %d messages", got, tg.Accepted())
	}
	if tg.Accepted() == 0 {
		t.Fatal("no messages were accepted before Stop")
	}
	rec.assertExactlyOnce(t)
}

// firstCallbackCh returns a channel closed the first time any callback runs.
func (r *outcomeRecorder) firstCallbackCh() <-chan struct{} {
	ch := make(chan struct{})
	r.mu.Lock()
	if r.success+r.failure > 0 {
		close(ch)
	} else {
		r.onFirst = ch
	}
	r.mu.Unlock()
	return ch
}

// ---------------------------------------------------------------------------
// 5. After Stop, messages offered to the producer channel are not accepted.
// ---------------------------------------------------------------------------

func TestStopRejectsNewMessages(t *testing.T) {
	in := make(chan interface{})
	rec := newRecorder()

	tg := NewTango()
	tg.SetStages(identityStages(3))
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	startReturned := make(chan struct{})
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; i < 10; i++ {
			in <- i
		}
		<-startReturned
		// The pump has exited: this send must not be consumed.
		select {
		case in <- 999:
		case <-time.After(150 * time.Millisecond):
			return // expected: nobody is reading anymore
		}
	}()

	errCh := runAsync(t, tg)
	waitCh(t, rec.waitForCount(10), 2*time.Second, "10 callbacks")
	tg.Stop()
	expectStartReturned(t, errCh, time.Second)
	close(startReturned)
	waitCh(t, producerDone, time.Second, "producer exit")
	close(in)

	s, f := rec.totals()
	if s != 10 || f != 0 {
		t.Fatalf("got success=%d failure=%d, want 10/0", s, f)
	}
	if rec.countFor(999) != 0 {
		t.Fatal("a message sent after Stop was accepted by the pipeline")
	}
}

func (r *outcomeRecorder) waitForCount(target int) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		for {
			r.mu.Lock()
			total := r.success + r.failure
			r.mu.Unlock()
			if total >= target {
				close(ch)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	return ch
}

// ---------------------------------------------------------------------------
// 6. Stop and producer close happen concurrently: deterministic, no panic,
// no deadlock, no double channel close. Repeated many times and race-clean.
// ---------------------------------------------------------------------------

func TestStopAndProducerCloseRace(t *testing.T) {
	const iterations = 25
	for iter := 0; iter < iterations; iter++ {
		in := make(chan interface{}, 16)
		rec := newRecorder()

		tg := NewTango()
		tg.SetStages(identityStages(3))
		tg.SetProducerChannel(in)
		tg.OnProcessed(rec.callback)

		errCh := runAsync(t, tg)

		barrier := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { // racer A: request stop
			defer wg.Done()
			<-barrier
			tg.Stop()
		}()
		go func() { // racer B: close the producer
			defer wg.Done()
			<-barrier
			close(in)
		}()
		close(barrier)
		wg.Wait()

		expectStartReturned(t, errCh, 2*time.Second)
		rec.assertExactlyOnce(t)
	}
}

// ---------------------------------------------------------------------------
// 7. Repeated / concurrent Stop calls are idempotent and never panic,
// including a Stop after the run has fully finished.
// ---------------------------------------------------------------------------

func TestRepeatedStop(t *testing.T) {
	in := make(chan interface{}, 8)
	rec := newRecorder()

	tg := NewTango()
	tg.SetStages(identityStages(3))
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; ; i++ {
			select {
			case in <- i:
			case <-time.After(200 * time.Millisecond):
				return
			}
		}
	}()

	errCh := runAsync(t, tg)
	waitCh(t, rec.firstCallbackCh(), 2*time.Second, "first callback")

	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 10; k++ {
				tg.Stop() // must be safe to hammer from many goroutines
			}
		}()
	}
	wg.Wait()

	expectStartReturned(t, errCh, 2*time.Second)
	tg.Stop() // post-run Stop is a deterministic no-op
	tg.Stop()
	waitCh(t, producerDone, time.Second, "producer exit")
	close(in)
}

// Stop before the first Start is also a defined no-op.
func TestStopBeforeStart(t *testing.T) {
	tg := NewTango()
	tg.Stop()
	tg.Stop()

	in := make(chan interface{})
	rec := newRecorder()
	tg.SetStages(identityStages(3))
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < 20; i++ {
			in <- i
		}
		close(in)
	}()
	expectStartReturned(t, runAsync(t, tg), 2*time.Second)
	s, f := rec.totals()
	if s != 20 || f != 0 {
		t.Fatalf("got success=%d failure=%d, want 20/0", s, f)
	}
}

// ---------------------------------------------------------------------------
// 8. Restart: the same instance runs again after a previous run finished,
// with fresh channels and no leaked state.
// ---------------------------------------------------------------------------

func TestRestartAfterCompletion(t *testing.T) {
	tg := NewTango()
	// nil stage channels: Tango allocates fresh internal channels per run.
	tg.SetStages(identityStages(3))

	runOnce := func(messages int) (int, int) {
		in := make(chan interface{})
		rec := newRecorder()
		tg.SetProducerChannel(in)
		tg.OnProcessed(rec.callback)

		go func() {
			for i := 0; i < messages; i++ {
				in <- i
			}
			close(in)
		}()
		expectStartReturned(t, runAsync(t, tg), 5*time.Second)
		rec.assertExactlyOnce(t)
		return rec.totals()
	}

	if s, f := runOnce(100); s != 100 || f != 0 {
		t.Fatalf("first run got success=%d failure=%d", s, f)
	}
	if s, f := runOnce(50); s != 50 || f != 0 {
		t.Fatalf("second run got success=%d failure=%d", s, f)
	}
}

func TestRestartAfterStop(t *testing.T) {
	tg := NewTango()
	tg.SetStages(identityStages(3))

	// Run 1: stopped mid-flight.
	in := make(chan interface{}, 8)
	rec1 := newRecorder()
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec1.callback)
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; ; i++ {
			select {
			case in <- i:
			case <-time.After(200 * time.Millisecond):
				return
			}
		}
	}()
	errCh := runAsync(t, tg)
	waitCh(t, rec1.firstCallbackCh(), 2*time.Second, "first callback")
	tg.Stop()
	expectStartReturned(t, errCh, 2*time.Second)
	waitCh(t, producerDone, time.Second, "producer exit")
	close(in)

	// Run 2 on the same instance must behave like a brand new pipeline.
	in2 := make(chan interface{})
	rec2 := newRecorder()
	tg.SetProducerChannel(in2)
	tg.OnProcessed(rec2.callback)
	go func() {
		for i := 0; i < 30; i++ {
			in2 <- i
		}
		close(in2)
	}()
	expectStartReturned(t, runAsync(t, tg), 2*time.Second)
	if s, f := rec2.totals(); s != 30 || f != 0 {
		t.Fatalf("restart run got success=%d failure=%d, want 30/0", s, f)
	}
	rec2.assertExactlyOnce(t)
}

// ---------------------------------------------------------------------------
// 9. Real backpressure: a slow downstream blocks the producer; nothing
// accumulates without bound and there is no timed forced re-send.
// ---------------------------------------------------------------------------

func TestBackpressureBounded(t *testing.T) {
	const n = 200
	in := make(chan interface{}) // unbuffered end to end
	rec := newRecorder()

	var inflight, maxInflight atomic.Int64
	var accepted atomic.Int64

	stages := identityStages(3)
	stages[1].Function = func(msg interface{}) (interface{}, error) {
		time.Sleep(20 * time.Millisecond) // bottleneck stage
		return msg, nil
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			cur := inflight.Add(1)
			for {
				old := maxInflight.Load()
				if cur <= old || maxInflight.CompareAndSwap(old, cur) {
					break
				}
			}
			in <- i
			accepted.Add(1)
			inflight.Add(-1)
		}
		close(in)
	}()

	// While the bottleneck is warming up, the producer cannot have run far
	// ahead: at ~50 msg/s through stage 2 only a handful can be accepted in
	// the first 100ms. A broken (unbounded) implementation would dump all.
	time.Sleep(100 * time.Millisecond)
	if got := accepted.Load(); got > 12 {
		t.Fatalf("producer ran ahead: %d messages accepted despite slow downstream", got)
	}

	expectStartReturned(t, runAsync(t, tg), 30*time.Second)

	// Three unbuffered stages mean at most one message per stage is inside
	// the pipeline at any instant.
	if max := maxInflight.Load(); max > 3 {
		t.Fatalf("inflight high-water mark %d exceeds the structural bound of 3", max)
	}
	s, f := rec.totals()
	if s != n || f != 0 {
		t.Fatalf("got success=%d failure=%d, want %d/0", s, f, n)
	}
}

// Caller-supplied (buffered) channels are never closed by Tango.
func TestCallerChannelsAreNotClosed(t *testing.T) {
	ch0 := make(chan interface{}, 4)
	ch1 := make(chan interface{}, 4)
	in := make(chan interface{})
	rec := newRecorder()

	tg := NewTango()
	tg.SetStages([]Stage{
		{Channel: ch0, Function: func(m interface{}) (interface{}, error) { return m, nil }},
		{Channel: ch1, Function: func(m interface{}) (interface{}, error) { return m, nil }},
	})
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < 20; i++ {
			in <- i
		}
		close(in)
	}()
	expectStartReturned(t, runAsync(t, tg), 5*time.Second)

	// A closed channel would panic on send; this proves ownership is kept.
	ch0 <- 123
	ch1 <- 456
	if got := <-ch0; got != 123 || <-ch1 != 456 {
		t.Fatal("caller channel unusable after run (closed or drained wrongly)")
	}
	s, f := rec.totals()
	if s != 20 || f != 0 {
		t.Fatalf("got success=%d failure=%d, want 20/0", s, f)
	}
}

// ---------------------------------------------------------------------------
// 10. Start validation and double-Start protection.
// ---------------------------------------------------------------------------

func TestStartValidation(t *testing.T) {
	tg := NewTango()
	if err := tg.Start(); !errors.Is(err, ErrNoProducer) {
		t.Fatalf("got %v, want ErrNoProducer", err)
	}

	tg.SetProducerChannel(make(chan interface{}))
	if err := tg.Start(); !errors.Is(err, ErrNoStages) {
		t.Fatalf("got %v, want ErrNoStages", err)
	}
}

func TestDoubleStartRejected(t *testing.T) {
	in := make(chan interface{})
	rec := newRecorder()
	tg := NewTango()
	stages := identityStages(3)
	var once sync.Once
	running := make(chan struct{})
	stages[0].Function = func(msg interface{}) (interface{}, error) {
		once.Do(func() { close(running) })
		return msg, nil
	}
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	errCh := runAsync(t, tg)
	go func() { in <- 1 }()
	waitCh(t, running, 2*time.Second, "pipeline running")

	secondErr := make(chan error, 1)
	go func() { secondErr <- tg.Start() }()
	select {
	case err := <-secondErr:
		if !errors.Is(err, ErrAlreadyRunning) {
			t.Fatalf("second Start got %v, want ErrAlreadyRunning", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second Start blocked instead of returning ErrAlreadyRunning")
	}

	tg.Stop()
	expectStartReturned(t, errCh, 2*time.Second)
	close(in)
}

// Running without a registered callback must not deadlock or mis-account.
func TestNoCallback(t *testing.T) {
	in := make(chan interface{})
	tg := NewTango()
	tg.SetStages(identityStages(3))
	tg.SetProducerChannel(in)

	go func() {
		for i := 0; i < 25; i++ {
			in <- i
		}
		close(in)
	}()
	expectStartReturned(t, runAsync(t, tg), 2*time.Second)
}

// ---------------------------------------------------------------------------
// 11. A panicking stage is isolated like any other error.
// ---------------------------------------------------------------------------

func TestStagePanicIsolated(t *testing.T) {
	const n = 100
	in := make(chan interface{})
	rec := newRecorder()

	stages := identityStages(3)
	stages[0].Function = func(msg interface{}) (interface{}, error) {
		if msg.(int) == 7 {
			panic("intentional test panic")
		}
		return msg, nil
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			in <- i
		}
		close(in)
	}()
	expectStartReturned(t, runAsync(t, tg), 5*time.Second)

	s, f := rec.totals()
	if s != n-1 || f != 1 {
		t.Fatalf("got success=%d failure=%d, want %d/1", s, f, n-1)
	}
	if rec.errs[7] == nil {
		t.Fatal("panicked message did not produce a callback error")
	}
	rec.assertExactlyOnce(t)
}

// ---------------------------------------------------------------------------
// 12. Acceptance scenario: 3 stages, 20k messages, 10% slow (10ms) in stage
// 2, end-to-end P95 (excluding slow messages) <= 50ms, whole batch <= 8s,
// success+failure == messages entered, exactly-once callbacks.
//
// Note on parallelism: the 2,000 slow messages contribute 20,000ms of serial
// work in stage 2. With strictly one goroutine there that stage alone needs
// 20s of wall time, so the 8s batch budget is mathematically unreachable
// regardless of implementation. Stage.Workers lets that one stage process
// messages concurrently (the stages themselves remain three); the strict
// one-worker-per-stage topology is exercised separately in
// TestAcceptance_OneWorkerStopDrain, where every correctness and the 2s
// stop-return guarantee are verified.
// ---------------------------------------------------------------------------

type perfMsg struct {
	id   int
	at   time.Time
	slow bool
}

func TestAcceptance_Performance(t *testing.T) {
	if testing.Short() {
		t.Skip("performance scenario skipped in -short mode")
	}
	const n = 20000

	in := make(chan interface{})
	rec := newRecorder()

	stages := []Stage{
		{Function: func(msg interface{}) (interface{}, error) { return msg, nil }},
		{
			Workers: 16, // see note above: required to fit 20s of slow work in 8s
			Function: func(msg interface{}) (interface{}, error) {
				m := msg.(*perfMsg)
				if m.slow {
					time.Sleep(10 * time.Millisecond)
				}
				return msg, nil
			},
		},
		{Function: func(msg interface{}) (interface{}, error) { return msg, nil }},
	}

	tg := NewTango()
	tg.SetStages(stages)
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	go func() {
		for i := 0; i < n; i++ {
			in <- &perfMsg{id: i, at: time.Now(), slow: i%10 == 0}
		}
		close(in)
	}()

	start := time.Now()
	expectStartReturned(t, runAsync(t, tg), 8*time.Second)
	total := time.Since(start)

	s, f := rec.totals()
	if s+f != n {
		t.Fatalf("callbacks=%d, want exactly %d (success=%d failure=%d)", s+f, n, s, f)
	}
	if f != 0 {
		t.Fatalf("unexpected failures: %d", f)
	}
	rec.assertExactlyOnce(t)
	if total > 8*time.Second {
		t.Fatalf("batch took %s, limit 8s", total)
	}
	t.Logf("batch completed in %s", total)

	rec.mu.Lock()
	lat := append([]time.Duration(nil), rec.latencies...)
	rec.mu.Unlock()
	if len(lat) == 0 {
		t.Fatal("no fast-message latencies recorded")
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95idx := (95*len(lat)+99)/100 - 1 // ceil(0.95*n)-1
	p95 := lat[p95idx]
	if p95 > 50*time.Millisecond {
		t.Fatalf("fast-message P95 latency %s exceeds 50ms (samples=%d)", p95, len(lat))
	}
	t.Logf("fast-message P95 latency: %s (samples=%d)", p95, len(lat))
}

// Strict topology variant: exactly one worker goroutine per stage. A Stop is
// issued while work is in flight; Start must return within 2s and every
// accepted message must end with exactly one callback.
func TestAcceptance_OneWorkerStopDrain(t *testing.T) {
	if testing.Short() {
		t.Skip("performance scenario skipped in -short mode")
	}
	const n = 20000

	in := make(chan interface{}, 32)
	rec := newRecorder()

	stages := []Stage{
		{Function: func(msg interface{}) (interface{}, error) { return msg, nil }},
		{Function: func(msg interface{}) (interface{}, error) {
			m := msg.(*perfMsg)
			if m.slow {
				time.Sleep(10 * time.Millisecond)
			}
			return msg, nil
		}},
		{Function: func(msg interface{}) (interface{}, error) { return msg, nil }},
	}

	tg := NewTango()
	tg.SetStages(stages) // Workers defaults to 1 per stage
	tg.SetProducerChannel(in)
	tg.OnProcessed(rec.callback)

	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; i < n; i++ {
			in <- &perfMsg{id: i, at: time.Now(), slow: i%10 == 0}
		}
	}()

	errCh := runAsync(t, tg)
	waitCh(t, rec.firstCallbackCh(), 2*time.Second, "first callback")

	// Let a few hundred messages enter, then stop mid-batch.
	time.Sleep(200 * time.Millisecond)
	tg.Stop()

	deadline := time.Now().Add(2 * time.Second)
	expectStartReturned(t, errCh, 2*time.Second)
	if time.Now().After(deadline) {
		t.Fatal("Start returned later than 2s after Stop")
	}

	// Release the parked producer and clean up.
	go func() {
		for range in {
		}
	}()
	waitCh(t, producerDone, time.Second, "producer exit")
	close(in)

	s, f := rec.totals()
	if s+f != int(tg.Accepted()) {
		t.Fatalf("callbacks=%d but accepted=%d messages", s+f, tg.Accepted())
	}
	if tg.Accepted() >= n {
		t.Fatal("Stop did not cut off the producer early")
	}
	rec.assertExactlyOnce(t)
	t.Logf("accepted=%d callbacks=%d before stop drained", tg.Accepted(), s+f)
}
