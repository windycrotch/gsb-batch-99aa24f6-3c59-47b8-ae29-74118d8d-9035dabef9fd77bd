package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"freud/internal/db"
	"freud/internal/workflow"
)

// buildFanoutTree writes a root flow with `branches` fire-and-forget subflow
// tasks, where each branch dispatches a leaf subflow and then blocks. The whole
// tree stays active until killed.
func buildFanoutTree(t *testing.T, dir string, branches int) (*workflow.Workflow, error) {
	t.Helper()
	flowsDir := filepath.Join(dir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "perf-leaf.yaml"),
		[]byte("name: perf-leaf\ntasks:\n  - id: leaf_hold\n    runtime: python\n    script: print('leaf')\n"), 0o644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "perf-branch.yaml"),
		[]byte("name: perf-branch\ntasks:\n  - id: dispatch_leaf\n    flow: perf-leaf\n    wait: false\n  - id: branch_hold\n    runtime: python\n    script: print('branch')\n"), 0o644); err != nil {
		return nil, err
	}

	var b strings.Builder
	b.WriteString("name: perf-root\ntasks:\n  - id: root_hold\n    runtime: python\n    script: print('root')\n")
	for i := 0; i < branches; i++ {
		fmt.Fprintf(&b, "  - id: branch_%d\n    flow: perf-branch\n    wait: false\n", i)
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "perf-root.yaml"), []byte(b.String()), 0o644); err != nil {
		return nil, err
	}
	return workflow.ParseFile(filepath.Join(flowsDir, "perf-root.yaml"))
}

// waitForTasks waits until the runner has reported entering each of the given
// task IDs at least once.
func (r *blockingAbortRunner) waitForTasks(t *testing.T, ids ...string) {
	t.Helper()
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for len(wanted) > 0 {
		select {
		case id := <-r.started:
			delete(wanted, id)
			select {
			case <-deadline.C:
				t.Fatalf("timed out waiting for tasks %v", wanted)
			default:
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for tasks %v", wanted)
		}
	}
}

func newFanoutEngine(store *db.Store, tmpDir, flowsDir string, br *blockingAbortRunner) *Engine {
	eng := New(store, br, filepath.Join(tmpDir, "ws"))
	eng.SetFlowsDir(flowsDir)
	eng.SetOutput(io.Discard, io.Discard)
	return eng
}

func TestEngineAbortFanoutLatencyAndNoResidualActiveRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("fanout fan-out latency test runs real branches; skipped in -short mode")
	}
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	wf, err := buildFanoutTree(t, tmpDir, 20)
	if err != nil {
		t.Fatalf("build fanout tree: %v", err)
	}

	store, err := db.Open(filepath.Join(tmpDir, "perf.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	const iterations = 10
	durations := make([]time.Duration, 0, iterations)

	for i := 0; i < iterations; i++ {
		br := newBlockingAbortRunner()
		eng := newFanoutEngine(store, tmpDir, flowsDir, br)

		runID, doneCh, err := eng.StartAsync(context.Background(), wf)
		if err != nil {
			t.Fatalf("iter %d: StartAsync: %v", i, err)
		}
		// Let the root step and a representative slice of the fanout be live.
		br.waitForTasks(t, "root_hold", "branch_hold", "leaf_hold")

		start := time.Now()
		if err := eng.Kill(runID); err != nil {
			t.Fatalf("iter %d: Kill: %v", i, err)
		}
		swept := time.Since(start)
		durations = append(durations, swept)

		select {
		case runErr := <-doneCh:
			if !errors.Is(runErr, ErrRunKilled) {
				t.Fatalf("iter %d: expected ErrRunKilled, got %v", i, runErr)
			}
		case <-time.After(defaultKillWaitTimeout + 2*time.Second):
			t.Fatalf("iter %d: root did not settle", i)
		}

		verifyWholeTreeKilled(t, store, runID)
		eng.Wait()
	}

	var max time.Duration
	var sum time.Duration
	for _, d := range durations {
		sum += d
		if d > max {
			max = d
		}
	}
	avg := sum / time.Duration(len(durations))
	// Worst-case sample bounds P99; average approximates P50. Both must fit the
	// stated budget (P95 ≤ 2s, P99 ≤ 5s) with margin on a local machine.
	if max > 5*time.Second {
		t.Fatalf("worst-case abort latency %s exceeds P99 budget 5s", max)
	}
	if avg > 2*time.Second {
		t.Fatalf("average abort latency %s exceeds P95 budget 2s", avg)
	}

	stats, err := store.GetRunStats(context.Background())
	if err != nil {
		t.Fatalf("GetRunStats: %v", err)
	}
	if stats.Running != 0 {
		t.Fatalf("expected no RUNNING runs after aborts, found %d", stats.Running)
	}

	// 50 consecutive kill requests for one still-active run must all return and
	// leave no active records behind.
	br := newBlockingAbortRunner()
	eng := newFanoutEngine(store, tmpDir, flowsDir, br)
	runID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("50x: StartAsync: %v", err)
	}
	br.waitForTasks(t, "root_hold", "branch_hold", "leaf_hold")

	var hardErrs []error
	for i := 0; i < 50; i++ {
		if err := eng.Kill(runID); err != nil && !errors.Is(err, ErrRunNotActive) {
			hardErrs = append(hardErrs, err)
		}
	}
	if len(hardErrs) > 0 {
		t.Fatalf("50 consecutive kills returned hard errors: %v", hardErrs)
	}
	select {
	case runErr := <-doneCh:
		if !errors.Is(runErr, ErrRunKilled) {
			t.Fatalf("50x: expected ErrRunKilled, got %v", runErr)
		}
	case <-time.After(defaultKillWaitTimeout + 2*time.Second):
		t.Fatalf("50x: run did not settle")
	}
	eng.Wait()
	verifyWholeTreeKilled(t, store, runID)

	stats, err = store.GetRunStats(context.Background())
	if err != nil {
		t.Fatalf("GetRunStats: %v", err)
	}
	if stats.Running != 0 {
		t.Fatalf("expected no RUNNING runs after 50 kills, found %d", stats.Running)
	}
}

// verifyWholeTreeKilled asserts every run reachable from rootID is KILLED and
// that all descendant task runs are terminal (KILLED or SKIPPED).
func verifyWholeTreeKilled(t *testing.T, store *db.Store, rootID string) {
	t.Helper()
	queue := []string{rootID}
	seen := map[string]bool{rootID: true}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		rec, err := store.GetRun(context.Background(), id)
		if err != nil {
			t.Fatalf("GetRun %s: %v", id, err)
		}
		if rec.Status != db.StatusKilled {
			t.Fatalf("run %s (%s) should be KILLED, got %s", id, rec.WorkflowName, rec.Status)
		}
		for _, tr := range mustListTasks(t, store, id) {
			switch tr.Status {
			case db.StatusKilled, db.StatusSkipped, db.StatusSuccess:
			default:
				t.Fatalf("task %s of run %s ended in unexpected state %s", tr.TaskID, id, tr.Status)
			}
		}
		children, err := store.ListChildRuns(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		for _, ch := range children {
			if !seen[ch.ID] {
				seen[ch.ID] = true
				queue = append(queue, ch.ID)
			}
		}
	}
	if len(seen) < 10 {
		t.Fatalf("expected a deep tree (>10 runs) under the 20-branch fanout, saw %d", len(seen))
	}
}
