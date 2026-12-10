//go:build integration

package agentpg

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/youssefsiam38/agentpg/driver"
)

// TestIntegrationHappyPathCompletesOnce proves the normal (non-cancelled,
// non-rescued) flow still converges to completed with exactly one batch, one
// user message, one assistant message, and a finalized_at timestamp.
func TestIntegrationHappyPathCompletesOnce(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()

	client := startTestClient(t, pool, fake.URL(), uniqueInstanceID("happy"))
	agentID := createTestAgent(t, client, "agent-happy")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)
	runID, err := client.Run(context.Background(), sessionID, agentID, "hello happy path", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	waitForRunState(t, pool, runID, 10*time.Second, string(RunStateCompleted))

	if got := countUserMessages(t, pool, runID); got != 1 {
		t.Fatalf("expected 1 user message, got %d", got)
	}
	if got := countAssistantMessages(t, pool, runID); got != 1 {
		t.Fatalf("expected 1 assistant message, got %d", got)
	}
	if got := len(fake.Submissions()); got != 1 {
		t.Fatalf("expected exactly 1 batch submission, got %d", got)
	}
	if got := batchCountByRun(t, pool, runID); got != 1 {
		t.Fatalf("expected 1 persisted batch, got %d", got)
	}

	var finalized *time.Time
	if err := pool.QueryRow(context.Background(),
		"SELECT finalized_at FROM agentpg_runs WHERE id = $1", runID,
	).Scan(&finalized); err != nil {
		t.Fatalf("read finalized_at: %v", err)
	}
	if finalized == nil {
		t.Fatal("completed run has no finalized_at")
	}
}

// TestIntegrationCancelBeforeBatchPersist covers the boundary case: a batch is
// submitted successfully to the API, but cancellation is accepted before the
// worker persists the local batch binding. The run must still converge to
// cancelled and must never produce an assistant message.
func TestIntegrationCancelBeforeBatchPersist(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()

	client := startTestClient(t, pool, fake.URL(), uniqueInstanceID("cancel-persist"))
	agentID := createTestAgent(t, client, "agent-cancel-persist")
	sessionID, err := client.NewSession(context.Background(), nil, nil)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}

	runID, err := client.Run(context.Background(), sessionID, agentID, "hello", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	// Wait until the run reaches batch_submitting, then cancel immediately and
	// repeatedly. The worker is somewhere between claim and batch persistence.
	waitForRunState(t, pool, runID, 5*time.Second,
		string(RunStateBatchSubmitting), string(RunStateBatchPending),
		string(RunStateCancelled))

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if runState(t, pool, runID) == string(RunStateCancelled) {
			break
		}
		if err := client.CancelRun(context.Background(), runID); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
	}

	waitForRunState(t, pool, runID, 5*time.Second, string(RunStateCancelled))

	// Give the poller plenty of time to do the wrong thing (write a message).
	time.Sleep(500 * time.Millisecond)

	if got := countAssistantMessages(t, pool, runID); got != 0 {
		t.Fatalf("cancelled run produced %d assistant messages, want 0", got)
	}
	if n := batchCountByRun(t, pool, runID); n > 1 {
		t.Fatalf("cancelled run has %d distinct batches, want <= 1", n)
	}
}

// TestIntegrationCancelAfterBatchSubmitted verifies that cancelling a run with
// an in-flight batch terminates the run, suppresses the late batch result, and
// keeps exactly one batch in flight at any time.
func TestIntegrationCancelAfterBatchSubmitted(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	// Keep batches in_progress until the test decides otherwise.
	fake.setAutoEnd(false)

	client := startTestClient(t, pool, fake.URL(), uniqueInstanceID("cancel-batch"))
	agentID := createTestAgent(t, client, "agent-cancel-batch")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)

	runID, err := client.Run(context.Background(), sessionID, agentID, "hello", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	// Wait for a batch to be persisted, then cancel.
	waitForRunState(t, pool, runID, 5*time.Second,
		string(RunStateBatchPending), string(RunStateBatchProcessing))
	if err := client.CancelRun(context.Background(), runID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	waitForRunState(t, pool, runID, 5*time.Second, string(RunStateCancelled))

	// The API cancel should have been requested.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && len(fake.Cancels()) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if len(fake.Cancels()) == 0 {
		t.Fatal("expected an API batch cancellation, got none")
	}

	// Even if the batch later ends and its result is polled, no assistant
	// message may be written.
	time.Sleep(500 * time.Millisecond)
	if got := countAssistantMessages(t, pool, runID); got != 0 {
		t.Fatalf("cancelled run produced %d assistant messages, want 0", got)
	}
	if got := batchCountByRun(t, pool, runID); got != 1 {
		t.Fatalf("cancelled run has %d batches, want exactly 1", got)
	}
}

// TestIntegrationRescueReattachesSameBatch proves that a rescued run whose
// batch is still in flight continues with the SAME batch and never triggers a
// duplicate submission (the root cause of duplicate replies/billing).
func TestIntegrationRescueReattachesSameBatch(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	fake.setAutoEnd(false)

	client := startTestClientNoRescue(t, pool, fake.URL(), uniqueInstanceID("rescue-reattach"))
	agentID := createTestAgent(t, client, "agent-rescue-reattach")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)
	runID, err := client.Run(context.Background(), sessionID, agentID, "hello", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	waitForRunState(t, pool, runID, 5*time.Second,
		string(RunStateBatchPending), string(RunStateBatchProcessing))

	// Snapshot the single in-flight batch before rescue.
	var beforeBatchID *string
	if err := pool.QueryRow(context.Background(),
		"SELECT batch_id FROM agentpg_iterations WHERE run_id = $1 ORDER BY iteration_number DESC LIMIT 1",
		runID,
	).Scan(&beforeBatchID); err != nil || beforeBatchID == nil {
		t.Fatalf("expected persisted batch before rescue: %v", err)
	}

	// Force the run to look stuck (old claim) and run the rescue scan directly.
	if _, err := pool.Exec(context.Background(),
		"UPDATE agentpg_runs SET claimed_at = NOW() - INTERVAL '10 minutes', stuck_since = NOW() - INTERVAL '10 minutes' WHERE id = $1", runID,
	); err != nil {
		t.Fatalf("age run: %v", err)
	}

	store := client.driver.Store()
	runs, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100)
	if err != nil {
		t.Fatalf("stuck scan: %v", err)
	}
	var found bool
	for _, r := range runs {
		if r.ID == runID {
			found = true
		}
	}
	if !found {
		t.Fatal("stuck scan did not return the aged run")
	}

	if err := store.RescueRun(context.Background(), runID); err != nil {
		t.Fatalf("rescue: %v", err)
	}

	// Rescue must re-attach to the same batch, not reset to pending. The live
	// poller may already have adopted it and advanced batch_pending ->
	// batch_processing, so both re-attach states are acceptable; the decisive
	// assertion is that the batch_id never changes.
	if state := runState(t, pool, runID); state != string(RunStateBatchPending) &&
		state != string(RunStateBatchProcessing) {
		t.Fatalf("post-rescue state = %s, want a batch re-attach state", state)
	}
	var afterBatchID *string
	if err := pool.QueryRow(context.Background(),
		"SELECT batch_id FROM agentpg_iterations WHERE run_id = $1 ORDER BY iteration_number DESC LIMIT 1",
		runID,
	).Scan(&afterBatchID); err != nil {
		t.Fatalf("read batch after rescue: %v", err)
	}
	if afterBatchID == nil || *afterBatchID != *beforeBatchID {
		t.Fatalf("batch changed after rescue: before=%v after=%v", beforeBatchID, afterBatchID)
	}

	// Let the live poller adopt and poll the rescued batch for a while; no new
	// batch submission may appear.
	time.Sleep(700 * time.Millisecond)
	if got := len(fake.Submissions()); got != 1 {
		t.Fatalf("expected exactly 1 batch submission after rescue, got %d", got)
	}
	if got := countAssistantMessages(t, pool, runID); got != 0 {
		t.Fatalf("rescued in-flight run wrote %d messages before batch ended", got)
	}
}

// TestIntegrationRescueExhaustionFailsRun verifies that when the rescue budget
// is exhausted the run is failed directly (with finalized_at) instead of being
// reset yet again.
func TestIntegrationRescueExhaustionFailsRun(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	fake.setAutoEnd(false)

	client := startTestClientNoRescue(t, pool, fake.URL(), uniqueInstanceID("rescue-max"))
	agentID := createTestAgent(t, client, "agent-rescue-max")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)
	runID, err := client.Run(context.Background(), sessionID, agentID, "hello", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	waitForRunState(t, pool, runID, 5*time.Second,
		string(RunStateBatchPending), string(RunStateBatchProcessing))

	// Exhaust the rescue budget and age the run.
	if _, err := pool.Exec(context.Background(),
		"UPDATE agentpg_runs SET rescue_attempts = 3, claimed_at = NOW() - INTERVAL '10 minutes', stuck_since = NOW() - INTERVAL '10 minutes' WHERE id = $1",
		runID,
	); err != nil {
		t.Fatalf("seed rescue attempts: %v", err)
	}

	store := client.driver.Store()
	runs, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100)
	if err != nil {
		t.Fatalf("stuck scan: %v", err)
	}
	var target uuid.UUID
	for _, r := range runs {
		if r.ID == runID {
			target = r.ID
		}
	}
	if target == uuid.Nil {
		// Diagnose why the scan skipped it: dump the row that drives the filter.
		var state string
		var claimedAt *time.Time
		var pendingTools int
		_ = pool.QueryRow(context.Background(),
			"SELECT state, claimed_at FROM agentpg_runs WHERE id=$1", runID,
		).Scan(&state, &claimedAt)
		_ = pool.QueryRow(context.Background(), `
			SELECT COUNT(*) FROM agentpg_tool_executions
			WHERE run_id=$1 AND state IN ('pending','running')
		`, runID).Scan(&pendingTools)
		t.Fatalf("over-budget run not in stuck scan: state=%s claimed_at=%v pending_tools=%d",
			state, claimedAt, pendingTools)
	}

	if err := store.FailStuckRun(context.Background(), runID, "rescue_failed", "budget exhausted"); err != nil {
		t.Fatalf("fail stuck run: %v", err)
	}

	waitForRunState(t, pool, runID, 5*time.Second, string(RunStateFailed))

	var finalized *time.Time
	if err := pool.QueryRow(context.Background(),
		"SELECT finalized_at FROM agentpg_runs WHERE id = $1", runID,
	).Scan(&finalized); err != nil {
		t.Fatalf("read finalized_at: %v", err)
	}
	if finalized == nil {
		t.Fatal("failed run has no finalized_at")
	}

	// A failed run must never be selected again.
	again, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100)
	if err != nil {
		t.Fatalf("second stuck scan: %v", err)
	}
	for _, r := range again {
		if r.ID == runID {
			t.Fatal("terminal failed run was selected for rescue again")
		}
	}

	// No duplicate batch submissions happened.
	if got := len(fake.Submissions()); got != 1 {
		t.Fatalf("expected 1 submission, got %d", got)
	}
}

// TestIntegrationRestartDoesNotDuplicateUserMessage simulates a process
// restart where the worker died after creating the first iteration and writing
// the user message but before any successful batch API call. After rescue
// resets the run and a worker reprocesses it, there must still be exactly one
// user message, one assistant message, and one real batch submission.
func TestIntegrationRestartDoesNotDuplicateUserMessage(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	// Keep autoEnd on so the retried batch completes normally.

	client := startTestClientNoRescue(t, pool, fake.URL(), uniqueInstanceID("restart"))
	agentID := createTestAgent(t, client, "agent-restart")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)
	runID, err := client.Run(context.Background(), sessionID, agentID, "hello restart", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	// Wait until the user message exists (the worker has claimed the run and
	// started processing) but then force the "died before any batch call"
	// state by removing the persisted batch binding.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if countUserMessages(t, pool, runID) >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := countUserMessages(t, pool, runID); got != 1 {
		t.Fatalf("expected 1 user message before simulated crash, got %d", got)
	}

	// Simulate a worker that died after creating the iteration but before any
	// successful batch API call: detach the iteration's batch fields (as if
	// the batch binding was never persisted) and age the claim. Production
	// leaves the iteration row in place; the replacement worker is responsible
	// for abandoning it and creating exactly one authoritative replacement.
	if _, err := pool.Exec(context.Background(), `
		UPDATE agentpg_iterations
		SET batch_id = NULL, batch_status = NULL, batch_request_id = NULL,
		    batch_submitted_at = NULL, started_at = NULL
		WHERE run_id = $1
	`, runID); err != nil {
		t.Fatalf("simulate crash (iteration): %v", err)
	}
	if _, err := pool.Exec(context.Background(), `
		UPDATE agentpg_runs
		SET state = 'batch_submitting',
		    claimed_at = NOW() - INTERVAL '10 minutes', stuck_since = NOW() - INTERVAL '10 minutes'
		WHERE id = $1
	`, runID); err != nil {
		t.Fatalf("simulate crash (run): %v", err)
	}

	store := client.driver.Store()
	if err := store.RescueRun(context.Background(), runID); err != nil {
		t.Fatalf("rescue: %v", err)
	}
	waitForRunState(t, pool, runID, 10*time.Second, string(RunStateCompleted))

	if got := countUserMessages(t, pool, runID); got != 1 {
		t.Fatalf("expected exactly 1 user message after restart+rescue, got %d", got)
	}
	if got := countAssistantMessages(t, pool, runID); got != 1 {
		t.Fatalf("expected exactly 1 assistant message after retry, got %d", got)
	}
	// The deleted iteration never completed an API call in this simulation, so
	// exactly one real batch submission must exist: the replacement batch.
	if got := len(fake.Submissions()); got != 1 {
		t.Fatalf("expected 1 actual API submission, got %d", got)
	}
}

// TestIntegrationTerminalRunNeverResurrected asserts that once a run is
// cancelled or failed, neither worker state writes nor the rescuer can move it
// back to an active state.
func TestIntegrationTerminalRunNeverResurrected(t *testing.T) {
	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	fake.setAutoEnd(false)

	client := startTestClientNoRescue(t, pool, fake.URL(), uniqueInstanceID("terminal-guard"))
	agentID := createTestAgent(t, client, "agent-terminal-guard")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)
	runID, err := client.Run(context.Background(), sessionID, agentID, "hello", nil)
	if err != nil {
		t.Fatalf("create run: %v", err)
	}
	waitForRunState(t, pool, runID, 5*time.Second,
		string(RunStateBatchPending), string(RunStateBatchProcessing))

	if err := client.CancelRun(context.Background(), runID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	waitForRunState(t, pool, runID, 5*time.Second, string(RunStateCancelled))

	store := client.driver.Store()

	// Direct guarded transitions must refuse to revive the run.
	applied, err := store.TransitionRunIfActive(context.Background(), runID,
		driver.RunState(string(RunStateBatchPending)), nil)
	if err != nil {
		t.Fatalf("guarded transition errored: %v", err)
	}
	if applied {
		t.Fatal("TransitionRunIfActive revived a cancelled run")
	}
	applied, err = store.FinalizeRunIfActive(context.Background(), runID,
		driver.RunState(string(RunStateCompleted)), map[string]any{"response_text": "late"})
	if err != nil {
		t.Fatalf("guarded finalize errored: %v", err)
	}
	if applied {
		t.Fatal("FinalizeRunIfActive overwrote a cancelled run")
	}

	// Rescue must be a no-op on a terminal run.
	if err := store.RescueRun(context.Background(), runID); err != nil {
		t.Fatalf("rescue on terminal run: %v", err)
	}
	if state := runState(t, pool, runID); state != string(RunStateCancelled) {
		t.Fatalf("rescue resurrected terminal run to %s", state)
	}

	// Age it and confirm the stuck scan never picks a terminal run.
	if _, err := pool.Exec(context.Background(),
		"UPDATE agentpg_runs SET claimed_at = NOW() - INTERVAL '10 minutes', stuck_since = NOW() - INTERVAL '10 minutes' WHERE id = $1", runID,
	); err != nil {
		t.Fatalf("age run: %v", err)
	}
	runs, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100)
	if err != nil {
		t.Fatalf("stuck scan: %v", err)
	}
	for _, r := range runs {
		if r.ID == runID {
			t.Fatal("terminal run selected by stuck scan")
		}
	}
}

// TestIntegrationCancelConcurrencyBudget exercises the pressure scenario at a
// reduced scale: many concurrent runs with a large fraction cancelled shortly
// after submission. Cancellations must converge quickly, no cancelled run may
// ever produce an assistant message, and at most one batch may exist per run.
func TestIntegrationCancelConcurrencyBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("concurrency budget test is long")
	}

	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	// Half the batches stay in flight so cancellation races with real polling.
	fake.setAutoEnd(false)

	// A long rescue window keeps the live rescuer out of the cancellation
	// race this test measures; worker intervals stay short for fast convergence.
	cfg := testClientConfig(fake.URL(), uniqueInstanceID("pressure"))
	cfg.RunRescueConfig = &RunRescueConfig{
		RescueInterval:    250 * time.Millisecond,
		RescueTimeout:     30 * time.Second,
		MaxRescueAttempts: 3,
	}
	client := startTestClientWithConfig(t, pool, cfg)
	agentID := createTestAgent(t, client, "agent-pressure")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)

	const total = 60
	const cancelGroup = 24 // ~40% cancelled shortly after submission

	runIDs := make([]uuid.UUID, total)
	for i := 0; i < total; i++ {
		id, err := client.Run(context.Background(), sessionID, agentID, "pressure prompt", nil)
		if err != nil {
			t.Fatalf("create run %d: %v", i, err)
		}
		runIDs[i] = id
	}

	// Wait for all runs to leave pending, then cancel the first group.
	waitAllLeavePending(t, pool, runIDs, 15*time.Second)

	// Pre-sized, index-addressed slice so goroutines never share a slice
	// header (an append would race under the race detector).
	latencies := make([]time.Duration, cancelGroup)
	var wg sync.WaitGroup
	for i := 0; i < cancelGroup; i++ {
		wg.Add(1)
		go func(idx int, id uuid.UUID) {
			defer wg.Done()
			start := time.Now()
			if err := client.CancelRun(context.Background(), id); err != nil {
				t.Errorf("cancel %s: %v", id, err)
				return
			}
			latencies[idx] = time.Since(start)
		}(i, runIDs[i])
	}
	wg.Wait()

	// Every cancelled run must reach the terminal state.
	for i := 0; i < cancelGroup; i++ {
		waitForRunState(t, pool, runIDs[i], 5*time.Second, string(RunStateCancelled))
	}

	// Drop zero entries from failed cancel attempts before computing P95.
	measured := latencies[:0]
	for _, d := range latencies {
		if d > 0 {
			measured = append(measured, d)
		}
	}
	latencies = measured

	// After the required 2s quiet window, no cancelled run may have an
	// assistant message and no run may carry more than one distinct batch.
	time.Sleep(2 * time.Second)
	for i := 0; i < cancelGroup; i++ {
		if got := countAssistantMessages(t, pool, runIDs[i]); got != 0 {
			t.Fatalf("cancelled run %s has %d assistant messages", runIDs[i], got)
		}
	}
	for _, id := range runIDs {
		if got := batchCountByRun(t, pool, id); got > 1 {
			t.Fatalf("run %s has %d distinct batches, want <= 1", id, got)
		}
	}

	if len(latencies) > 0 {
		p95 := percentile(latencies, 95)
		t.Logf("cancel confirmation P95=%s over %d cancels", p95, len(latencies))
		if p95 > 500*time.Millisecond {
			t.Fatalf("cancel P95 %s exceeds 500ms budget", p95)
		}
	}
}

// TestIntegrationStress200Runs40Cancelled reproduces the exact pressure
// scenario from the design brief: 200 concurrent runs, 40 of which are
// cancelled ~300ms after submission. It asserts the full observable budget:
//   - cancellation confirmation P95 <= 500ms
//   - no new assistant message for a cancelled run within the 2s quiet window
//   - at most one distinct batch per run
//   - every cancelled/failed run reaches a terminal state with finalized_at
func TestIntegrationStress200Runs40Cancelled(t *testing.T) {
	if testing.Short() {
		t.Skip("200-run stress test skipped in short mode")
	}

	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	// Keep batches in flight so cancellation races the poller realistically.
	fake.setAutoEnd(false)

	cfg := testClientConfig(fake.URL(), uniqueInstanceID("stress200"))
	cfg.MaxConcurrentRuns = 250
	cfg.MaxConcurrentTools = 250
	cfg.RunRescueConfig = &RunRescueConfig{
		RescueInterval:    250 * time.Millisecond,
		RescueTimeout:     30 * time.Second,
		MaxRescueAttempts: 3,
	}
	client := startTestClientWithConfig(t, pool, cfg)
	agentID := createTestAgent(t, client, "agent-stress200")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)

	const total = 200
	const cancelGroup = 40
	runIDs := make([]uuid.UUID, total)
	for i := 0; i < total; i++ {
		id, err := client.Run(context.Background(), sessionID, agentID, "stress prompt", nil)
		if err != nil {
			t.Fatalf("create run %d: %v", i, err)
		}
		runIDs[i] = id
	}

	// Stagger the 40 cancellations ~300ms after their submission windows.
	latencies := make([]time.Duration, cancelGroup)
	var wg sync.WaitGroup
	for i := 0; i < cancelGroup; i++ {
		wg.Add(1)
		go func(idx int, id uuid.UUID) {
			defer wg.Done()
			time.Sleep(300 * time.Millisecond)
			start := time.Now()
			if err := client.CancelRun(context.Background(), id); err != nil {
				t.Errorf("cancel %s: %v", id, err)
				return
			}
			latencies[idx] = time.Since(start)
		}(i, runIDs[i])
	}
	wg.Wait()

	// All cancelled runs must reach the terminal state promptly.
	for i := 0; i < cancelGroup; i++ {
		waitForRunState(t, pool, runIDs[i], 10*time.Second, string(RunStateCancelled))
	}

	// Required 2s quiet window after cancellation.
	time.Sleep(2 * time.Second)

	for i := 0; i < cancelGroup; i++ {
		if got := countAssistantMessages(t, pool, runIDs[i]); got != 0 {
			t.Fatalf("cancelled run %s produced %d assistant messages", runIDs[i], got)
		}
	}
	for _, id := range runIDs {
		if got := batchCountByRun(t, pool, id); got > 1 {
			t.Fatalf("run %s has %d distinct batches, want <= 1", id, got)
		}
	}

	// Every terminal run must carry finalized_at.
	var unfinalized int
	if err := pool.QueryRow(context.Background(), `
		SELECT COUNT(*) FROM agentpg_runs
		WHERE state IN ('completed','cancelled','failed') AND finalized_at IS NULL
	`).Scan(&unfinalized); err != nil {
		t.Fatalf("count unfinalized terminal runs: %v", err)
	}
	if unfinalized != 0 {
		t.Fatalf("%d terminal runs have no finalized_at", unfinalized)
	}

	measured := make([]time.Duration, 0, cancelGroup)
	for _, d := range latencies {
		if d > 0 {
			measured = append(measured, d)
		}
	}
	if p95 := percentile(measured, 95); p95 > 500*time.Millisecond {
		t.Fatalf("cancel P95 %s exceeds 500ms budget over %d cancels", p95, len(measured))
	} else {
		t.Logf("cancel confirmation P95=%s over %d cancels", p95, len(measured))
	}
}

// TestIntegrationRescueScanPerformance measures a single stuck-run scan over
// 100 stuck runs. The SQL function uses SKIP LOCKED and an indexed timestamp
// filter, so the round trip must stay well inside the 800ms budget.
func TestIntegrationRescueScanPerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("performance test skipped in short mode")
	}

	pool := newTestPool(t)
	resetDatabase(t, pool)
	fake := newFakeBatchService()
	defer fake.Close()
	fake.setAutoEnd(false)

	// The background rescuer is kept out of this measurement: the test seeds
	// budget-exhausted runs on purpose and drives the store directly, so a live
	// rescuer would otherwise fail them between scan rounds.
	cfg := testClientConfig(fake.URL(), uniqueInstanceID("rescue-perf"))
	cfg.MaxConcurrentRuns = 120
	cfg.RunRescueConfig = &RunRescueConfig{
		RescueInterval:    100 * time.Millisecond,
		RescueTimeout:     30 * time.Second,
		MaxRescueAttempts: 3,
	}
	client := startTestClientWithConfig(t, pool, cfg)
	agentID := createTestAgent(t, client, "agent-rescue-perf")
	sessionID, _ := client.NewSession(context.Background(), nil, nil)

	const n = 100
	ids := make([]uuid.UUID, n)
	for i := 0; i < n; i++ {
		id, err := client.Run(context.Background(), sessionID, agentID, "perf prompt", nil)
		if err != nil {
			t.Fatalf("create run %d: %v", i, err)
		}
		ids[i] = id
	}
	// Wait until every run has a persisted in-flight batch (a stable state the
	// rescuer can only re-attach to, never resubmit).
	waitForRunCondition(t, pool, ids, 20*time.Second,
		"COUNT(*) FILTER (WHERE state IN ('batch_pending','batch_processing')) = COUNT(*)",
		"all runs reach a batch state")

	// Age every run so the whole set is eligible, including some at the rescue
	// limit to exercise the fail-instead-of-reset branch.
	if _, err := pool.Exec(context.Background(), `
		UPDATE agentpg_runs
		SET claimed_at = NOW() - INTERVAL '10 minutes', stuck_since = NOW() - INTERVAL '10 minutes',
		    rescue_attempts = CASE WHEN random() < 0.2 THEN 3 ELSE 0 END
		WHERE NOT state IN ('completed', 'cancelled', 'failed')
	`); err != nil {
		t.Fatalf("seed stuck runs: %v", err)
	}

	// Stop the client before measuring so no background poller holds FOR UPDATE
	// row locks (which SKIP LOCKED would skip) during the timed scan.
	client.Stop(context.Background())

	// Unregistering the instance fires the orphan-cleanup trigger that fails
	// its claimed runs; undo that test-environment side effect and restore the
	// seeded stuck state so the scan sees the full deterministic set.
	if _, err := pool.Exec(context.Background(), `
		UPDATE agentpg_runs
		SET state = 'batch_pending',
		    finalized_at = NULL,
		    error_message = NULL,
		    error_type = NULL,
		    claimed_at = NOW() - INTERVAL '10 minutes',
		    stuck_since = NOW() - INTERVAL '10 minutes'
		WHERE NOT state IN ('completed', 'cancelled')
	`); err != nil {
		t.Fatalf("restore seeded stuck state: %v", err)
	}

	store := client.driver.Store()

	// Warm the planner/cache, then measure. With the workers stopped, every
	// aged non-terminal run is unlocked and therefore scannable.
	if _, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100); err != nil {
		t.Fatalf("warmup scan: %v", err)
	}

	const rounds = 5
	durations := make([]time.Duration, 0, rounds)
	for i := 0; i < rounds; i++ {
		start := time.Now()
		runs, err := store.GetStuckRuns(context.Background(), 250*time.Millisecond, 3, 100)
		durations = append(durations, time.Since(start))
		if err != nil {
			t.Fatalf("stuck scan round %d: %v", i, err)
		}
		if len(runs) != n {
			t.Fatalf("scan round %d returned %d runs, want %d", i, len(runs), n)
		}
	}
	p95 := percentile(durations, 95)
	t.Logf("rescue scan over %d stuck runs P95=%s (rounds=%d)", n, p95, rounds)
	if p95 > 800*time.Millisecond {
		t.Fatalf("rescue scan P95 %s exceeds 800ms budget", p95)
	}

	// Run the rescuer logic once and verify zero duplicate submissions: the
	// in-flight-batch runs must only be re-attached, never resubmitted.
	submissionsBefore := len(fake.Submissions())
	for _, id := range ids {
		var attempts int
		if err := pool.QueryRow(context.Background(),
			"SELECT rescue_attempts FROM agentpg_runs WHERE id = $1", id,
		).Scan(&attempts); err != nil {
			t.Fatalf("read attempts: %v", err)
		}
		if attempts >= 3 {
			if err := store.FailStuckRun(context.Background(), id, "rescue_failed", "budget"); err != nil {
				t.Fatalf("fail stuck: %v", err)
			}
			continue
		}
		if err := store.RescueRun(context.Background(), id); err != nil {
			t.Fatalf("rescue %s: %v", id, err)
		}
	}
	time.Sleep(500 * time.Millisecond)
	if got := len(fake.Submissions()) - submissionsBefore; got != 0 {
		t.Fatalf("rescue produced %d duplicate batch submissions, want 0", got)
	}
}

// waitAllLeavePending blocks until every run is in a non-pending state.
func waitAllLeavePending(t *testing.T, pool *pgxpool.Pool, runIDs []uuid.UUID, timeout time.Duration) {
	t.Helper()
	waitForRunCondition(t, pool, runIDs, timeout,
		"COUNT(*) FILTER (WHERE state = 'pending') = 0",
		"all runs leave pending")
}

// waitForRunCondition polls an aggregate boolean predicate over the given runs
// until it holds or the deadline expires. The predicate is a SQL expression
// evaluated over the whole set, e.g. "COUNT(*) = $1".
func waitForRunCondition(t *testing.T, pool *pgxpool.Pool, runIDs []uuid.UUID, timeout time.Duration, predicate, description string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var ok bool
		err := pool.QueryRow(context.Background(),
			"SELECT "+predicate+" FROM agentpg_runs WHERE id = ANY($1)",
			runIDs,
		).Scan(&ok)
		if err != nil {
			t.Fatalf("wait condition (%s): %v", description, err)
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition %q not met within %s", description, timeout)
}

func percentile(ds []time.Duration, p int) time.Duration {
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	if len(cp) == 0 {
		return 0
	}
	idx := (len(cp) * p) / 100
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}
