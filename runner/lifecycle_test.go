//go:build unit

package runner

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hugolhafner/go-streams/kafka"
	mockkafka "github.com/hugolhafner/go-streams/kafka/mock"
	"github.com/hugolhafner/go-streams/logger"
	streamsotel "github.com/hugolhafner/go-streams/otel"
	"github.com/hugolhafner/go-streams/task"
	"github.com/hugolhafner/go-streams/topology"
	"github.com/stretchr/testify/require"
)

// lifecycleHarness wires a topology, mock client and runner together.
type lifecycleHarness struct {
	pr     *PartitionedRunner
	client *mockkafka.Client
	errCh  chan error
	cancel context.CancelFunc
}

func newLifecycleHarness(
	t *testing.T,
	topo *topology.Topology,
	client *mockkafka.Client,
	opts ...PartitionedOption,
) *lifecycleHarness {
	t.Helper()

	factory, err := task.NewTopologyTaskFactory(topo, logger.NewNoopLogger())
	require.NoError(t, err)

	allOpts := append([]PartitionedOption{WithLogger(logger.NewNoopLogger())}, opts...)
	runnerFactory := NewPartitionedRunner(allOpts...)

	r, err := runnerFactory(topo, factory, client, client, streamsotel.Noop())
	require.NoError(t, err)

	pr := r.(*PartitionedRunner)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
	})

	return &lifecycleHarness{pr: pr, client: client, errCh: errCh, cancel: cancel}
}

// stop cancels the run context and waits for Run to return. A non-nil runner
// error is returned to the caller so tests can distinguish clean shutdown
// from a worker fail-fast during cancellation.
func (h *lifecycleHarness) stop(t *testing.T, timeout time.Duration) error {
	t.Helper()
	h.cancel()

	select {
	case err := <-h.errCh:
		return err
	case <-time.After(timeout):
		t.Fatalf("runner did not stop within %s", timeout)
		return nil
	}
}

func lifecycleTP() kafka.TopicPartition {
	return kafka.TopicPartition{Topic: "input", Partition: 0}
}

func countKeys(keys []string, prefix string) int {
	n := 0
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// Path 1: pause -> stage -> drain -> resume hysteresis and the acceptance
// budget: 300 messages, ~1ms processing each, buffer 20, resume watermark 0.25
// (depth <= 5). Pause events must not exceed 25 and must scale with buffer
// headroom rather than message count.
// ---------------------------------------------------------------------------

func TestLifecycle_Acceptance_PauseBudget300(t *testing.T) {
	const totalRecords = 300
	const bufferSize = 20
	const resumeThreshold = 0.25
	const maxPauses = 25

	var mu sync.Mutex
	var processedOrder []string

	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		// ~1ms per record, matching the acceptance workload
		time.Sleep(time.Millisecond)
		mu.Lock()
		processedOrder = append(processedOrder, k)
		mu.Unlock()
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(5))
	for i := 0; i < totalRecords; i++ {
		client.AddRecords(
			"input", 0,
			mockkafka.SimpleRecord(fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i)),
		)
	}

	h := newLifecycleHarness(
		t, topo, client,
		WithChannelBufferSize(bufferSize),
		WithResumeThreshold(resumeThreshold),
	)
	tp := lifecycleTP()

	start := time.Now()
	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == totalRecords
	}, 30*time.Second, 25*time.Millisecond, "all 300 records must be processed")
	elapsed := time.Since(start)

	require.Empty(t, h.pr.PausedPartitions(), "partition must be resumed after the load drains")

	pauses := client.PauseEventCount(tp)
	resumeWatermark := int(resumeThreshold * float64(bufferSize))
	t.Logf(
		"OBSERVATION pause-budget: records=%d processing=1ms buffer=%d watermark=%d "+
			"pause_events=%d budget<=%d elapsed=%s",
		totalRecords, bufferSize, resumeWatermark, pauses, maxPauses, elapsed,
	)
	require.LessOrEqual(t, pauses, maxPauses,
		"pause events %d exceed acceptance budget %d (hysteresis must bound pauses by buffer headroom)",
		pauses, maxPauses)

	// The bound must be structural: each pause cycle consumes at least
	// buffer-watermark = 15 records of headroom.
	require.LessOrEqual(t, pauses, totalRecords/(bufferSize-resumeWatermark)+5)

	// Within-partition ordering must survive every pause/resume cycle.
	expected := make([]string, totalRecords)
	for i := range expected {
		expected[i] = fmt.Sprintf("k%03d", i)
	}
	mu.Lock()
	got := append([]string(nil), processedOrder...)
	mu.Unlock()
	require.Equal(t, expected, got, "records must be processed in offset order across pause cycles")

	require.NoError(t, h.stop(t, 10*time.Second))
}

// ---------------------------------------------------------------------------
// Path 1 (timing): while the next Poll is blocked for 2s, staged records must
// all be processed and the partition resumed within 1s. The capacity-signaled
// drain loop must drive this without waiting for the blocked poll.
// ---------------------------------------------------------------------------

func TestLifecycle_Acceptance_DrainStagedWithinOneSecond(t *testing.T) {
	const stagedRecords = 5

	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		time.Sleep(20 * time.Millisecond)
		return k, v, nil
	})

	client := mockkafka.NewClient(
		mockkafka.WithMaxPollRecords(10),
		mockkafka.WithPollDelay(2*time.Second), // next poll blocks 2s
	)
	for i := 0; i < stagedRecords; i++ {
		client.AddRecords(
			"input", 0,
			mockkafka.SimpleRecord(fmt.Sprintf("d%d", i), fmt.Sprintf("v%d", i)),
		)
	}

	h := newLifecycleHarness(t, topo, client, WithChannelBufferSize(1))
	tp := lifecycleTP()

	// The first poll itself carries the 2s delay; wait for the pause it causes.
	require.Eventually(t, func() bool {
		return len(h.pr.PausedPartitions()) == 1
	}, 8*time.Second, 10*time.Millisecond, "partition should pause after the first (delayed) batch")

	// Measure the drain window: from the paused state until every staged record
	// is produced and the partition is resumed.
	drainStart := time.Now()
	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == stagedRecords &&
			len(h.pr.PausedPartitions()) == 0
	}, time.Second, 5*time.Millisecond,
		"staged records must drain and partition resume within 1s while Poll is blocked 2s")
	drainElapsed := time.Since(drainStart)

	t.Logf(
		"OBSERVATION drain-while-poll-blocked: poll_block=2s records=%d "+
			"drain_and_resume_window=%s deadline=1s pause_events=%d",
		stagedRecords, drainElapsed, client.PauseEventCount(tp),
	)
	require.Less(t, drainElapsed, time.Second, "drain window must fit the 1s acceptance deadline")
	require.False(t, client.IsPaused(tp), "consumer pause marker must be cleared after resume")

	require.NoError(t, h.stop(t, 10*time.Second))
}

// ---------------------------------------------------------------------------
// Path 2: revocation must clear staged records AND the pause marker (runner
// state and consumer state); re-assignment of the same partition must start
// fetching immediately and process the new generation in order.
// ---------------------------------------------------------------------------

func TestLifecycle_RevokeReassign_ClearsStateAndFetchesImmediately(t *testing.T) {
	tp := lifecycleTP()

	var mu sync.Mutex
	var processed []string

	// The first record blocks until the gate closes, so backpressure and
	// staging are definitely active when revocation arrives.
	blockGate := make(chan struct{})
	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		if k == "block" {
			select {
			case <-blockGate:
			case <-ctx.Done():
				return k, v, ctx.Err()
			}
		}
		mu.Lock()
		processed = append(processed, k)
		mu.Unlock()
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(10))
	client.AddRecords(
		"input", 0,
		mockkafka.SimpleRecord("block", "v0"),
		mockkafka.SimpleRecord("old-1", "v1"),
		mockkafka.SimpleRecord("old-2", "v2"),
		mockkafka.SimpleRecord("old-3", "v3"),
	)

	h := newLifecycleHarness(
		t, topo, client,
		WithChannelBufferSize(1),
		WithWorkerShutdownTimeout(2*time.Second),
		WithDrainTimeout(5*time.Second),
	)

	require.Eventually(t, func() bool {
		return h.pr.WorkerCount() == 1
	}, 3*time.Second, 10*time.Millisecond, "initial worker should be assigned")

	require.Eventually(t, func() bool {
		return len(h.pr.PausedPartitions()) == 1 && h.pr.PendingDepths()[tp] > 0
	}, 3*time.Second, 10*time.Millisecond, "pause + staged records must be active before revoke")

	t.Logf("OBSERVATION reassign: pause_events_before_revoke=%d pending=%d",
		client.PauseEventCount(tp), h.pr.PendingDepths()[tp])

	// Run the revocation concurrently with releasing the blocked record so the
	// old generation's worker can stop promptly.
	revokeDone := make(chan struct{})
	go func() {
		client.TriggerRevoke([]kafka.TopicPartition{tp})
		close(revokeDone)
	}()
	close(blockGate)

	select {
	case <-revokeDone:
	case <-time.After(10 * time.Second):
		t.Fatal("OnRevoked did not complete within 10s")
	}

	// Every trace of the old backpressure generation must be gone.
	require.Eventually(t, func() bool {
		return h.pr.WorkerCount() == 0 &&
			len(h.pr.PausedPartitions()) == 0 &&
			len(h.pr.PendingDepths()) == 0 &&
			!client.IsPaused(tp)
	}, 3*time.Second, 10*time.Millisecond,
		"revocation must clear workers, staged records, pause set and consumer pause marker")

	// Re-assign the SAME partition to this runner (the production failure mode:
	// partition comes back to the same consumer after a rebalance).
	client.TriggerAssign([]kafka.TopicPartition{tp})

	require.Eventually(t, func() bool {
		return h.pr.WorkerCount() == 1
	}, 3*time.Second, 10*time.Millisecond, "a fresh worker must be created on re-assignment")

	require.False(t, client.IsPaused(tp),
		"consumer must be resumed immediately after re-assignment (no stale pause marker)")
	require.Empty(t, h.pr.PausedPartitions(),
		"runner must not carry the old paused marker into the new generation")

	// Fresh records appended after re-assignment must be fetched and processed
	// without any manual resume.
	const newCount = 8
	for i := 0; i < newCount; i++ {
		client.AddRecords(
			"input", 0,
			mockkafka.SimpleRecord(fmt.Sprintf("new-%02d", i), fmt.Sprintf("nv%d", i)),
		)
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return countKeys(processed, "new-") == newCount
	}, 5*time.Second, 10*time.Millisecond,
		"re-assigned partition must process new records immediately")

	require.Empty(t, h.pr.PausedPartitions(), "new generation should end unpaused")
	require.False(t, client.IsPaused(tp), "consumer pause marker must stay clear")

	mu.Lock()
	var gotNew []string
	for _, k := range processed {
		if strings.HasPrefix(k, "new-") {
			gotNew = append(gotNew, k)
		}
	}
	mu.Unlock()
	expectedNew := make([]string, newCount)
	for i := range expectedNew {
		expectedNew[i] = fmt.Sprintf("new-%02d", i)
	}
	require.Equal(t, expectedNew, gotNew, "new generation must preserve per-partition order")

	require.NoError(t, h.stop(t, 10*time.Second))
}

// TestLifecycle_RebalanceCycles_CleanEachGeneration repeats revoke/reassign of
// the same partition under sustained backpressure, guarding against state
// leakage that only appears after several rebalance generations (and under
// the race detector).
func TestLifecycle_RebalanceCycles_CleanEachGeneration(t *testing.T) {
	const cycles = 6
	tp := lifecycleTP()

	var mu sync.Mutex
	processed := make(map[string]int)

	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		processed[k]++
		mu.Unlock()
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(4))
	// Seed the partition so initial Subscribe auto-assigns it.
	client.AddRecords("input", 0, mockkafka.SimpleRecord("seed", "s"))

	h := newLifecycleHarness(
		t, topo, client,
		WithChannelBufferSize(1),
		WithResumeThreshold(0.5),
		WithWorkerShutdownTimeout(2*time.Second),
		WithDrainTimeout(5*time.Second),
	)

	require.Eventually(t, func() bool { return h.pr.WorkerCount() == 1 },
		3*time.Second, 10*time.Millisecond, "initial assignment")

	for cycle := 0; cycle < cycles; cycle++ {
		batchPrefix := fmt.Sprintf("c%d-", cycle)
		for j := 0; j < 6; j++ {
			client.AddRecords("input", 0,
				mockkafka.SimpleRecord(fmt.Sprintf("%sk%d", batchPrefix, j), "v"))
		}

		// Slow processing + buffer 1 makes the paused window observable.
		require.Eventually(t, func() bool {
			return len(h.pr.PausedPartitions()) == 1
		}, 3*time.Second, 10*time.Millisecond, "cycle %d: backpressure should pause", cycle)

		client.TriggerRevoke([]kafka.TopicPartition{tp})

		require.Eventually(t, func() bool {
			return h.pr.WorkerCount() == 0 &&
				len(h.pr.PausedPartitions()) == 0 &&
				len(h.pr.PendingDepths()) == 0 &&
				!client.IsPaused(tp)
		}, 3*time.Second, 10*time.Millisecond, "cycle %d: revoke must reset all state", cycle)

		client.TriggerAssign([]kafka.TopicPartition{tp})

		require.Eventually(t, func() bool { return h.pr.WorkerCount() == 1 },
			3*time.Second, 10*time.Millisecond, "cycle %d: reassignment worker", cycle)
		require.False(t, client.IsPaused(tp), "cycle %d: consumer resumed on assign", cycle)

		// Post-assignment records must flow in the fresh generation.
		for j := 0; j < 3; j++ {
			client.AddRecords("input", 0,
				mockkafka.SimpleRecord(fmt.Sprintf("%spost%d", batchPrefix, j), "p"))
		}

		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return processed[batchPrefix+"post0"] == 1 &&
				processed[batchPrefix+"post1"] == 1 &&
				processed[batchPrefix+"post2"] == 1
		}, 5*time.Second, 10*time.Millisecond, "cycle %d: post-assign records must process", cycle)

		require.Empty(t, h.pr.PausedPartitions(), "cycle %d: no paused residue", cycle)
	}

	t.Logf("OBSERVATION rebalance-cycles: %d revoke/reassign cycles completed with clean state", cycles)

	require.NoError(t, h.stop(t, 10*time.Second))
}

// ---------------------------------------------------------------------------
// Path 3: on shutdown every successfully processed (marked) offset must be
// committed within the 30s budget; the commit must carry the full high-water
// mark of completed records.
// ---------------------------------------------------------------------------

func TestLifecycle_Shutdown_CommitsAllProcessedOffsets(t *testing.T) {
	const totalRecords = 20
	tp := lifecycleTP()

	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		time.Sleep(time.Millisecond)
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(10))
	records := make([]kafka.ConsumerRecord, 0, totalRecords)
	for i := 0; i < totalRecords; i++ {
		records = append(records, mockkafka.Record(
			fmt.Sprintf("s%02d", i), fmt.Sprintf("v%02d", i),
		).WithOffset(int64(i)).Build())
	}
	client.AddRecords("input", 0, records...)

	h := newLifecycleHarness(
		t, topo, client,
		WithChannelBufferSize(20),
		WithResumeThreshold(0.25),
		WithWorkerShutdownTimeout(10*time.Second),
		WithDrainTimeout(15*time.Second),
	)

	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == totalRecords
	}, 15*time.Second, 25*time.Millisecond, "all records processed before shutdown")

	// All processed records must already be marked (mark happens after each
	// successful process) and no commit has happened yet in this runner.
	require.Eventually(t, func() bool {
		return client.MarkedOffsets()[tp].Offset == int64(totalRecords)
	}, 3*time.Second, 10*time.Millisecond, "all offsets should be marked")
	require.Equal(t, 0, client.CommitCount(), "runner must not commit before shutdown")

	shutdownStart := time.Now()
	stopErr := h.stop(t, 30*time.Second)
	shutdownElapsed := time.Since(shutdownStart)

	require.NoError(t, stopErr, "runner should shut down cleanly")
	t.Logf("OBSERVATION shutdown-commit happy: records=%d shutdown_elapsed=%s budget=30s commits=%d",
		totalRecords, shutdownElapsed, client.CommitCount())
	require.Less(t, shutdownElapsed, 30*time.Second, "shutdown commit must complete within 30s")

	committed, ok := client.CommittedOffset(tp)
	require.True(t, ok, "offsets must be committed on shutdown")
	require.Equal(t, int64(totalRecords), committed.Offset,
		"every marked (processed) offset must be committed, no mark lost")
	require.Equal(t, 1, client.CommitCount(), "exactly one final commit expected")
}

// TestLifecycle_Shutdown_DoesNotCommitUnfinishedPrefix verifies the other half
// of the commit contract: when a record is still in flight (blocked) at
// shutdown, only the completed prefix is committed; the unfinished record and
// everything after it is not marked and therefore not committed.
func TestLifecycle_Shutdown_DoesNotCommitUnfinishedPrefix(t *testing.T) {
	const totalRecords = 12
	const blockedIndex = 5 // k05 is the 6th record; k00..k04 complete first

	tp := lifecycleTP()

	entered := make(chan struct{})
	var enteredOnce sync.Once
	release := make(chan struct{})

	topo := createMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		if k == fmt.Sprintf("k%02d", blockedIndex) {
			enteredOnce.Do(func() { close(entered) })
			select {
			case <-release:
				return k, v, nil
			case <-ctx.Done():
				// Simulates a processor that gives up when shutdown cancels it.
				return k, v, ctx.Err()
			}
		}
		time.Sleep(time.Millisecond)
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(12))
	records := make([]kafka.ConsumerRecord, 0, totalRecords)
	for i := 0; i < totalRecords; i++ {
		records = append(records, mockkafka.Record(
			fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i),
		).WithOffset(int64(i)).Build())
	}
	client.AddRecords("input", 0, records...)

	h := newLifecycleHarness(
		t, topo, client,
		WithChannelBufferSize(8),
		WithWorkerShutdownTimeout(2*time.Second),
		WithDrainTimeout(5*time.Second),
	)

	// Wait until the blocked record is actually being processed; the five
	// preceding records have completed and been marked by then (in-order).
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked record was never reached")
	}

	require.Eventually(t, func() bool {
		return client.MarkedOffsets()[tp].Offset == int64(blockedIndex)
	}, 3*time.Second, 10*time.Millisecond,
		"exactly the completed prefix (offsets 0..4 -> next offset 5) should be marked")

	shutdownStart := time.Now()
	stopErr := h.stop(t, 30*time.Second)
	shutdownElapsed := time.Since(shutdownStart)
	close(release) // unblock any lingering goroutine after the assertion path

	// The worker may fail-fast on the cancelled in-flight record (default
	// Fail handler); the runner still runs its shutdown commit via defer.
	if stopErr != nil {
		t.Logf("OBSERVATION shutdown-partial: runner returned expected processing stop: %v", stopErr)
	}
	t.Logf("OBSERVATION shutdown-commit partial: completed_prefix=%d shutdown_elapsed=%s commit=%v",
		blockedIndex, shutdownElapsed, stopErr == nil)
	require.Less(t, shutdownElapsed, 30*time.Second)

	committed, ok := client.CommittedOffset(tp)
	require.True(t, ok, "completed prefix offsets must be committed")
	require.Equal(t, int64(blockedIndex), committed.Offset,
		"only the fully processed prefix may be committed; blocked/later records must not be")
}
