package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/schema"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/transform"
)

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

type prensioFakeSink struct {
	mu         sync.Mutex
	delivered  []string // GTIDs in invocation order
	failCalls  int      // number of leading Write calls that return an error
	writeCalls int
	closed     bool
	closeErr   error
}

func (s *prensioFakeSink) Write(msgs []cdc_event.CDCEvent, ctx context.Context) error {
	s.mu.Lock()
	s.writeCalls++
	call := s.writeCalls
	fail := call <= s.failCalls
	s.mu.Unlock()

	// Respect cancellation like a real blocking produce would.
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if fail {
		return errors.New("kafka broker unavailable (injected)")
	}
	for i := range msgs {
		s.mu.Lock()
		s.delivered = append(s.delivered, msgs[i].GetGTID())
		s.mu.Unlock()
	}
	return nil
}

func (s *prensioFakeSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return s.closeErr
}

func (s *prensioFakeSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.delivered))
	copy(out, s.delivered)
	return out
}

func (s *prensioFakeSink) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

type prensioFakeState struct {
	mu        sync.Mutex
	committed string
	saves     []string
	failCalls int // leading Save calls that fail
	saveCalls int
	closed    bool
}

func (s *prensioFakeState) Save(ctx context.Context, gtid string) error {
	s.mu.Lock()
	s.saveCalls++
	call := s.saveCalls
	fail := call <= s.failCalls
	s.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if fail {
		return errors.New("state topic unavailable (injected)")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = gtid
	s.saves = append(s.saves, gtid)
	return nil
}

func (s *prensioFakeState) Gtid() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.committed
}

func (s *prensioFakeState) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *prensioFakeState) snapshotSaves() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.saves))
	copy(out, s.saves)
	return out
}

func (s *prensioFakeState) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

type prensioFakeSource struct {
	mu         sync.Mutex
	initGtid   string
	runStarted chan struct{}
	closedCh   chan struct{}
	closeOnce  sync.Once
}

func newFakeSource() *prensioFakeSource {
	return &prensioFakeSource{
		runStarted: make(chan struct{}),
		closedCh:   make(chan struct{}),
	}
}

func (s *prensioFakeSource) Init(lastGtid string) error {
	s.mu.Lock()
	s.initGtid = lastGtid
	s.mu.Unlock()
	return nil
}

func (s *prensioFakeSource) Run(ctx context.Context) error {
	close(s.runStarted)
	<-ctx.Done()
	return ctx.Err()
}

func (s *prensioFakeSource) Close() {
	s.closeOnce.Do(func() { close(s.closedCh) })
}

func (s *prensioFakeSource) Query(_ string) (*mysql.Result, error) { return nil, nil }

func (s *prensioFakeSource) wasClosed() bool {
	select {
	case <-s.closedCh:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Test event construction
// ---------------------------------------------------------------------------

const prensioTestUUID = "00000000-0000-0000-0000-000000000001"

func prensioTestGTID(gno int64) string {
	return fmt.Sprintf("%s:%d", prensioTestUUID, gno)
}

func prensioMakeTestEvent(t *testing.T, gno int64, marker string) cdc_event.CDCEvent {
	t.Helper()
	gtidSet, err := mysql.ParseGTIDSet("mysql", prensioTestGTID(gno))
	if err != nil {
		t.Fatalf("parse gtid: %v", err)
	}
	tbl := &schema.Table{
		Schema: "testdb",
		Name:   "testtbl",
		Columns: []schema.TableColumn{
			{Name: "id", Type: schema.TYPE_NUMBER},
			{Name: "marker", Type: schema.TYPE_STRING},
		},
	}
	row := [][]interface{}{{gno, []byte(marker)}}
	raw := &canal.RowsEvent{
		Table:  tbl,
		Action: canal.InsertAction,
		Rows:   row,
	}
	return cdc_event.NewCDCEvent(raw, &gtidSet)
}

func prensioNewTestPipeline(t *testing.T, sink eventSink, state stateStore, source eventSource) *CDCPipeline {
	t.Helper()
	trn, err := transform.NewTransform(&config.CDCConfig{})
	if err != nil {
		t.Fatalf("transform: %v", err)
	}
	ch := make(chan cdc_event.CDCEvent, 16)
	p := newCDCPipeline("unit-pipe", &config.CDCConfig{}, ch)
	p.sink = sink
	p.state = state
	p.source = source
	p.transf = trn
	return p
}

func prensioStartPipeline(t *testing.T, p *CDCPipeline) {
	t.Helper()
	go func() {
		_ = p.Run(context.Background())
	}()
	// Wait for the source goroutine to be scheduled; the processor selects on
	// the channel immediately regardless.
	time.Sleep(20 * time.Millisecond)
}

// prensioWaitFor polls condition until it returns true or the timeout elapses.
func prensioWaitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// Happy path: events are delivered and checkpoints persisted strictly in
// order; Close releases every dependency and Run returns.
func TestPrensioOrderedDeliveryAndCleanShutdown(t *testing.T) {
	sink := &prensioFakeSink{}
	state := &prensioFakeState{}
	src := newFakeSource()
	p := prensioNewTestPipeline(t, sink, state, src)
	prensioStartPipeline(t, p)

	for gno := int64(1); gno <= 5; gno++ {
		p.rawEventCh <- prensioMakeTestEvent(t, gno, fmt.Sprintf("m-%d", gno))
	}

	prensioWaitFor(t, 3*time.Second, "5 deliveries", func() bool {
		return len(sink.snapshot()) == 5
	})
	prensioWaitFor(t, 3*time.Second, "5 state saves", func() bool {
		return len(state.snapshotSaves()) == 5
	})

	wantGTIDs := []string{prensioTestGTID(1), prensioTestGTID(2), prensioTestGTID(3), prensioTestGTID(4), prensioTestGTID(5)}
	if got := sink.snapshot(); !prensioEqualStrings(got, wantGTIDs) {
		t.Fatalf("delivery order = %v, want %v", got, wantGTIDs)
	}
	if got := state.snapshotSaves(); !prensioEqualStrings(got, wantGTIDs) {
		t.Fatalf("checkpoint order = %v, want %v", got, wantGTIDs)
	}
	if state.Gtid() != prensioTestGTID(5) {
		t.Fatalf("committed gtid = %q, want %q", state.Gtid(), prensioTestGTID(5))
	}
	if p.Status() != StatusRunning {
		t.Fatalf("status = %s, want running", p.Status())
	}

	p.Close()

	select {
	case <-p.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after Close")
	}
	if !sink.isClosed() {
		t.Error("sink was not closed")
	}
	if !state.isClosed() {
		t.Error("state store was not closed")
	}
	if !src.wasClosed() {
		t.Error("source was not closed")
	}
	if p.Status() != StatusStopped {
		t.Fatalf("status after Close = %s, want stopped", p.Status())
	}
}

// Sink budget exhaustion: the pipeline stops itself, reports Failed, releases
// all connections, and never checkpoints the unconfirmed event.
func TestPrensioSinkFailureStopsPipelineWithoutCheckpoint(t *testing.T) {
	sink := &prensioFakeSink{failCalls: 10} // every Write fails (budget exhausted)
	state := &prensioFakeState{}
	src := newFakeSource()
	p := prensioNewTestPipeline(t, sink, state, src)
	prensioStartPipeline(t, p)

	p.rawEventCh <- prensioMakeTestEvent(t, 1, "doomed")

	prensioWaitFor(t, 5*time.Second, "pipeline failed status", func() bool {
		return p.Status() == StatusFailed
	})

	select {
	case <-p.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after terminal failure")
	}

	if err := p.Err(); err == nil {
		t.Fatal("expected terminal error, got nil")
	} else {
		t.Logf("terminal error: %v", err)
	}
	if got := state.snapshotSaves(); len(got) != 0 {
		t.Fatalf("state must not advance for an unconfirmed event, saves=%v", got)
	}
	if state.Gtid() != "" {
		t.Fatalf("committed gtid must stay empty, got %q", state.Gtid())
	}
	if !sink.isClosed() || !state.isClosed() || !src.wasClosed() {
		t.Fatalf("resources not released: sink=%v state=%v source=%v",
			sink.isClosed(), state.isClosed(), src.wasClosed())
	}

	// Close after self-termination must not overwrite the Failed status and
	// must be prompt (Run already finished).
	p.Close()
	if p.Status() != StatusFailed {
		t.Fatalf("status after Close = %s, want failed preserved", p.Status())
	}
}

// State write failure after a confirmed sink write: delivery happened, but
// the checkpoint must not advance and the pipeline must stop.
func TestPrensioStateFailureDoesNotAdvanceCheckpoint(t *testing.T) {
	sink := &prensioFakeSink{}
	state := &prensioFakeState{failCalls: 10} // state writes never succeed
	src := newFakeSource()
	p := prensioNewTestPipeline(t, sink, state, src)
	prensioStartPipeline(t, p)

	p.rawEventCh <- prensioMakeTestEvent(t, 7, "delivered-but-no-checkpoint")

	prensioWaitFor(t, 5*time.Second, "pipeline failed", func() bool {
		return p.Status() == StatusFailed
	})
	select {
	case <-p.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	delivered := sink.snapshot()
	if len(delivered) != 1 || delivered[0] != prensioTestGTID(7) {
		t.Fatalf("expected exactly one downstream delivery of g7, got %v", delivered)
	}
	if state.Gtid() != "" {
		t.Fatalf("checkpoint advanced despite state failure: %q", state.Gtid())
	}
	if state.saveCalls == 0 {
		t.Fatal("expected state Save to be attempted")
	}
}

// Restart / failure cross-cycle bound: an event delivered but not durably
// checkpointed is replayed at most once after restart, so no change is seen
// more than twice across the whole lifecycle; fully checkpointed events are
// not replayed.
func TestPrensioRestartReplayAtMostTwice(t *testing.T) {
	sharedState := &prensioFakeState{}
	sharedCounter := &prensioSharedCounter{}

	// Generation 1: E1..E3 all succeed and checkpoint through g3.
	sink1 := &prensioCountingSink{counter: sharedCounter}
	src1 := newFakeSource()
	p1 := prensioNewTestPipeline(t, sink1, sharedState, src1)
	prensioStartPipeline(t, p1)
	for gno := int64(1); gno <= 3; gno++ {
		p1.rawEventCh <- prensioMakeTestEvent(t, gno, fmt.Sprintf("ev-%d", gno))
	}
	prensioWaitFor(t, 3*time.Second, "gen1 checkpoint g3", func() bool {
		return sharedState.Gtid() == prensioTestGTID(3)
	})
	p1.Close()
	<-p1.runDone

	// Generation 2: E4 is delivered to the sink but its state write fails
	// (simulating the state-topic outage / crash window). The pipeline stops;
	// durable checkpoint remains g3.
	failingState := &prensioFailAfterSaveState{inner: sharedState, failGTID: prensioTestGTID(4)}
	sink2 := &prensioCountingSink{counter: sharedCounter}
	src2 := newFakeSource()
	p2 := prensioNewTestPipeline(t, sink2, failingState, src2)
	prensioStartPipeline(t, p2)
	p2.rawEventCh <- prensioMakeTestEvent(t, 4, "ev-4")
	prensioWaitFor(t, 5*time.Second, "gen2 failed on state", func() bool {
		return p2.Status() == StatusFailed
	})
	<-p2.runDone
	if sharedState.Gtid() != prensioTestGTID(3) {
		t.Fatalf("durable checkpoint must remain g3 after state failure, got %q", sharedState.Gtid())
	}

	// Generation 3 (restart after recovery): the source resumes from g3 and
	// re-reads the uncheckpointed tail E4 then E5.
	sink3 := &prensioCountingSink{counter: sharedCounter}
	src3 := newFakeSource()
	p3 := prensioNewTestPipeline(t, sink3, sharedState, src3)
	prensioStartPipeline(t, p3)
	p3.rawEventCh <- prensioMakeTestEvent(t, 4, "ev-4-replay")
	p3.rawEventCh <- prensioMakeTestEvent(t, 5, "ev-5")
	prensioWaitFor(t, 3*time.Second, "gen3 checkpoint g5", func() bool {
		return sharedState.Gtid() == prensioTestGTID(5)
	})
	p3.Close()
	<-p3.runDone

	counts := sharedCounter.snapshot()
	for gno := int64(1); gno <= 3; gno++ {
		if counts[prensioTestGTID(gno)] != 1 {
			t.Errorf("checkpointed g%d delivered %d times, want exactly 1", gno, counts[prensioTestGTID(gno)])
		}
	}
	if counts[prensioTestGTID(4)] != 2 {
		t.Errorf("uncheckpointed g4 delivered %d times across retry/restart, want at most 2",
			counts[prensioTestGTID(4)])
	}
	if counts[prensioTestGTID(5)] != 1 {
		t.Errorf("g5 delivered %d times, want 1", counts[prensioTestGTID(5)])
	}
}

// A pipeline whose processor is interrupted by Close while idle must shut
// down promptly and Run must return (all goroutines released).
func TestPrensioCloseWhileIdleReturnsPromptly(t *testing.T) {
	p := prensioNewTestPipeline(t, &prensioFakeSink{}, &prensioFakeState{}, newFakeSource())
	prensioStartPipeline(t, p)
	time.Sleep(100 * time.Millisecond)

	p.Close()
	select {
	case <-p.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop promptly on Close while idle")
	}
}

// ---------------------------------------------------------------------------
// Shared counting fakes for the restart test
// ---------------------------------------------------------------------------

type prensioSharedCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func (c *prensioSharedCounter) add(gtid string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = make(map[string]int)
	}
	c.counts[gtid]++
}

func (c *prensioSharedCounter) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

type prensioCountingSink struct {
	counter *prensioSharedCounter
}

func (s *prensioCountingSink) Write(msgs []cdc_event.CDCEvent, _ context.Context) error {
	for i := range msgs {
		s.counter.add(msgs[i].GetGTID())
	}
	return nil
}

func (s *prensioCountingSink) Close() error { return nil }

// prensioFailAfterSaveState wraps the shared durable state but rejects the Save of a
// specific GTID (simulating a state-write outage for that checkpoint).
type prensioFailAfterSaveState struct {
	inner    *prensioFakeState
	failGTID string
}

func (s *prensioFailAfterSaveState) Save(ctx context.Context, gtid string) error {
	if gtid == s.failGTID {
		return errors.New("state write failed for g4 (injected)")
	}
	return s.inner.Save(ctx, gtid)
}

func (s *prensioFailAfterSaveState) Gtid() string { return s.inner.Gtid() }
func (s *prensioFailAfterSaveState) Close() error {
	return s.inner.Close()
}

func prensioEqualStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
