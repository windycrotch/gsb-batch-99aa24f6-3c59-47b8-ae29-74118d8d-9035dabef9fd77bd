package engine

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"freud/internal/db"
	"freud/internal/runner"
	"freud/internal/workflow"
)

// blockingAbortRunner blocks every task until it is released or its context is
// canceled, and records which tasks it entered. It lets the abort tests run
// without Docker or real timeouts.
type blockingAbortRunner struct {
	mu      sync.Mutex
	entered map[string]int
	gateMu  sync.Mutex
	gates   map[string]chan struct{}
	started chan string
}

func newBlockingAbortRunner() *blockingAbortRunner {
	return &blockingAbortRunner{
		entered: make(map[string]int),
		gates:   make(map[string]chan struct{}),
		started: make(chan string, 256),
	}
}

func (r *blockingAbortRunner) gate(taskID string) chan struct{} {
	r.gateMu.Lock()
	defer r.gateMu.Unlock()
	if ch, ok := r.gates[taskID]; ok {
		return ch
	}
	ch := make(chan struct{})
	r.gates[taskID] = ch
	return ch
}

func (r *blockingAbortRunner) RunTask(ctx context.Context, _ string, _ string, task workflow.Task) (*runner.Result, error) {
	r.mu.Lock()
	r.entered[task.ID]++
	r.mu.Unlock()

	select {
	case r.started <- task.ID:
	default:
	}

	gate := r.gate(task.ID)
	select {
	case <-gate:
		return &runner.Result{ExitCode: 0, Logs: "completed: " + task.ID}, nil
	case <-ctx.Done():
		return &runner.Result{ExitCode: -1, Logs: "partial log before kill: " + task.ID}, ctx.Err()
	}
}

func (r *blockingAbortRunner) enteredCount(taskID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.entered[taskID]
}

func (r *blockingAbortRunner) waitForTask(t *testing.T, taskID string) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case id := <-r.started:
			if id == taskID {
				return
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for task %q to start", taskID)
		}
	}
}

func TestEngineKillIsIdempotentAndReportsInactive(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "abort.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	br := newBlockingAbortRunner()
	eng := New(store, br, filepath.Join(tmpDir, "ws"))
	eng.SetOutput(io.Discard, io.Discard)

	wf := &workflow.Workflow{
		Name: "abort-idempotent",
		Tasks: []workflow.Task{
			{ID: "running_step", Runtime: workflow.RuntimePython, Script: "sleep"},
			{ID: "never_step", Runtime: workflow.RuntimePython, DependsOn: []string{"running_step"}, Script: "after"},
		},
	}

	runID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	br.waitForTask(t, "running_step")

	if err := eng.Kill(runID); err != nil {
		t.Fatalf("first Kill: %v", err)
	}
	select {
	case runErr := <-doneCh:
		if !errors.Is(runErr, ErrRunKilled) {
			t.Fatalf("expected ErrRunKilled, got %v", runErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for killed run to settle")
	}

	// Repeated kills after completion must be benign "already inactive" results.
	for i := 0; i < 5; i++ {
		if err := eng.Kill(runID); !errors.Is(err, ErrRunNotActive) {
			t.Fatalf("repeat Kill #%d: expected ErrRunNotActive, got %v", i, err)
		}
	}

	rec, err := store.GetRun(context.Background(), runID)
	if err != nil || rec.Status != db.StatusKilled {
		t.Fatalf("expected run KILLED, got %+v err=%v", rec, err)
	}
	tasks, err := store.ListTaskRuns(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	statuses := make(map[string]string, len(tasks))
	for _, tr := range tasks {
		statuses[tr.TaskID] = tr.Status
	}
	if statuses["running_step"] != db.StatusKilled {
		t.Fatalf("running_step should be KILLED, got %q", statuses["running_step"])
	}
	if statuses["never_step"] != db.StatusSkipped {
		t.Fatalf("never_step should be SKIPPED, got %q", statuses["never_step"])
	}
	if br.enteredCount("never_step") != 0 {
		t.Fatalf("never_step must not have executed")
	}
	for _, tr := range tasks {
		if tr.TaskID == "running_step" && !strings.Contains(tr.Logs.String, "partial log before kill") {
			t.Fatalf("killed task must retain pre-abort logs, got %q", tr.Logs.String)
		}
	}
}

func TestEngineKillPropagatesToSubflows(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFlow := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(flowsDir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writeFlow("child.yaml", "name: child-abort\ntasks:\n  - id: child_step\n    runtime: python\n    script: print('child')\n")
	writeFlow("parent.yaml", "name: parent-abort\ntasks:\n  - id: call_child\n    flow: child-abort\n")

	store, err := db.Open(filepath.Join(tmpDir, "abort-subflow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	br := newBlockingAbortRunner()
	eng := New(store, br, filepath.Join(tmpDir, "ws"))
	eng.SetFlowsDir(flowsDir)
	eng.SetOutput(io.Discard, io.Discard)

	wf, err := workflow.ParseFile(filepath.Join(flowsDir, "parent.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	parentID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	br.waitForTask(t, "child_step")

	if err := eng.Kill(parentID); err != nil {
		t.Fatalf("Kill parent: %v", err)
	}
	select {
	case runErr := <-doneCh:
		if !errors.Is(runErr, ErrRunKilled) {
			t.Fatalf("expected parent ErrRunKilled, got %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for killed parent")
	}

	rec, err := store.GetRun(context.Background(), parentID)
	if err != nil || rec.Status != db.StatusKilled {
		t.Fatalf("parent should be KILLED, got %+v err=%v", rec, err)
	}
	children, err := store.ListChildRuns(context.Background(), parentID)
	if err != nil || len(children) != 1 {
		t.Fatalf("expected 1 child run, got %+v err=%v", children, err)
	}
	child := children[0]
	if child.Status != db.StatusKilled {
		t.Fatalf("child run %s should be KILLED, got %s", child.ID, child.Status)
	}
	for _, tr := range mustListTasks(t, store, child.ID) {
		if tr.TaskID == "child_step" && tr.Status != db.StatusKilled {
			t.Fatalf("child task should be KILLED, got %s", tr.Status)
		}
	}
	if br.enteredCount("child_step") != 1 {
		t.Fatalf("child_step should run once and be killed, got %d", br.enteredCount("child_step"))
	}
}

func TestEngineConcurrentKillAndSubflowCreationNoEscape(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFlow := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(flowsDir, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writeFlow("leaf.yaml", "name: leaf-abort\ntasks:\n  - id: leaf_step\n    runtime: python\n    script: print('leaf')\n")
	// Each branch dispatches a leaf and then blocks, so the whole tree is still
	// active when the abort lands — the branches are genuine descendants that
	// must not escape.
	writeFlow("branch.yaml", "name: branch-abort\ntasks:\n  - id: call_leaf\n    flow: leaf-abort\n    wait: false\n  - id: branch_hold\n    runtime: python\n    script: print('branch')\n")
	// The root keeps a blocking `hold` step so it stays active while its
	// fire-and-forget branches are being created and registered.
	writeFlow("root.yaml", "name: root-abort\ntasks:\n  - id: hold\n    runtime: python\n    script: print('hold')\n  - id: b0\n    flow: branch-abort\n    wait: false\n  - id: b1\n    flow: branch-abort\n    wait: false\n  - id: b2\n    flow: branch-abort\n    wait: false\n  - id: b3\n    flow: branch-abort\n    wait: false\n")

	store, err := db.Open(filepath.Join(tmpDir, "abort-race.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	br := newBlockingAbortRunner()
	eng := New(store, br, filepath.Join(tmpDir, "ws"))
	eng.SetFlowsDir(flowsDir)
	eng.SetOutput(io.Discard, io.Discard)

	wf, err := workflow.ParseFile(filepath.Join(flowsDir, "root.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	rootID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	// Wait until the root's blocking step and at least one branch subflow are
	// live, so kills land while the subtree is being assembled.
	br.waitForTask(t, "hold")
	br.waitForTask(t, "branch_hold")
	br.waitForTask(t, "leaf_step")

	// Fire several kills concurrently while subflows are still being created,
	// so kills race against the create-then-register window.
	var killWG sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		killWG.Add(1)
		go func() {
			defer killWG.Done()
			errs <- eng.Kill(rootID)
		}()
	}

	select {
	case runErr := <-doneCh:
		if !errors.Is(runErr, ErrRunKilled) {
			t.Fatalf("expected root ErrRunKilled, got %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("root did not settle after concurrent kills")
	}
	killWG.Wait()
	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, ErrRunNotActive) {
			t.Fatalf("concurrent kill returned a hard error: %v", err)
		}
	}
	eng.Wait()

	// Every run in the tree must be KILLED — never SUCCESS/FAILED/RUNNING.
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
	if len(seen) < 2 {
		t.Fatalf("expected root plus child runs to be aborted, saw only %d run(s)", len(seen))
	}
	// Root tasks that were still running when the kill landed must end KILLED;
	// unstarted ones must be SKIPPED.
	rootTasks := mustListTasks(t, store, rootID)
	for _, tr := range rootTasks {
		if tr.Status == db.StatusRunning || tr.Status == db.StatusFailed {
			t.Fatalf("root task %s ended in unexpected state %s", tr.TaskID, tr.Status)
		}
	}
	if br.enteredCount("hold") != 1 {
		t.Fatalf("root hold step should have started once, got %d", br.enteredCount("hold"))
	}
	for _, tr := range rootTasks {
		if tr.TaskID == "hold" {
			if tr.Status != db.StatusKilled {
				t.Fatalf("in-flight root task hold should be KILLED, got %s", tr.Status)
			}
			if !strings.Contains(tr.Logs.String, "partial log before kill") {
				t.Fatalf("in-flight root task hold must retain pre-abort logs, got %q", tr.Logs.String)
			}
		}
	}

	// No active run records remain for the tree after abort.
	stats, err := store.GetRunStats(context.Background())
	if err != nil {
		t.Fatalf("GetRunStats: %v", err)
	}
	if stats.Running != 0 {
		t.Fatalf("expected 0 RUNNING runs after abort, found %d", stats.Running)
	}
}

func mustListTasks(t *testing.T, store *db.Store, runID string) []db.TaskRunRecord {
	t.Helper()
	tasks, err := store.ListTaskRuns(context.Background(), runID)
	if err != nil {
		t.Fatalf("ListTaskRuns %s: %v", runID, err)
	}
	return tasks
}

func TestEngineKillAfterFinishedRunReturnsInactive(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "abort-after.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "ws"))
	eng.SetOutput(io.Discard, io.Discard)

	wf := &workflow.Workflow{
		Name:  "quick-flow",
		Tasks: []workflow.Task{{ID: "only", Runtime: workflow.RuntimePython, Script: "print(1)"}},
	}
	runID, err := eng.Run(context.Background(), wf)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	rec, _ := store.GetRun(context.Background(), runID)
	if rec.Status != db.StatusSuccess {
		t.Fatalf("expected SUCCESS for completed run, got %s", rec.Status)
	}
	if err := eng.Kill(runID); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("Kill after completion: expected ErrRunNotActive, got %v", err)
	}
	rec, _ = store.GetRun(context.Background(), runID)
	if rec.Status != db.StatusSuccess {
		t.Fatalf("completed run status must not change on late kill, got %s", rec.Status)
	}
}
