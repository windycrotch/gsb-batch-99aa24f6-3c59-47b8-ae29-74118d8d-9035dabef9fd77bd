package engine

import (
	"context"
	"errors"
	"fmt"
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

type mockRunner struct {
	executed         []string
	capturedEnvs     map[string]map[string]string
	capturedIncludes map[string][]string
	capturedBaseDirs map[string]string
	failTask         string
	exitCode         int64
}

func (m *mockRunner) RunTask(_ context.Context, _ string, hostWorkspace string, task workflow.Task) (*runner.Result, error) {
	m.executed = append(m.executed, task.ID)
	if m.capturedEnvs == nil {
		m.capturedEnvs = make(map[string]map[string]string)
	}
	if m.capturedIncludes == nil {
		m.capturedIncludes = make(map[string][]string)
	}
	if m.capturedBaseDirs == nil {
		m.capturedBaseDirs = make(map[string]string)
	}
	m.capturedEnvs[task.ID] = task.Env
	m.capturedIncludes[task.ID] = task.Include
	m.capturedBaseDirs[task.ID] = task.BaseDir

	scriptsDir := filepath.Join(hostWorkspace, ".scripts")
	if _, err := os.Stat(scriptsDir); err != nil {
		return nil, err
	}

	if m.failTask == task.ID {
		return &runner.Result{ExitCode: m.exitCode, Logs: "task error output"}, nil
	}
	return &runner.Result{ExitCode: 0, Logs: "ok: " + task.ID}, nil
}

func TestEngineRunSuccess(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))

	wf := &workflow.Workflow{
		Name: "success-wf",
		Tasks: []workflow.Task{
			{ID: "t2", Runtime: workflow.RuntimeJS, DependsOn: []string{"t1"}, Script: "console.log(2)"},
			{ID: "t1", Runtime: workflow.RuntimePython, Script: "print(1)"},
		},
	}

	runID, err := eng.Run(context.Background(), wf)
	if err != nil {
		t.Fatalf("engine run failed: %v", err)
	}

	if len(mr.executed) != 2 || mr.executed[0] != "t1" || mr.executed[1] != "t2" {
		t.Fatalf("unexpected execution order: %v", mr.executed)
	}

	runRec, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if runRec.Status != db.StatusSuccess {
		t.Fatalf("expected run status SUCCESS, got %s", runRec.Status)
	}
}

func TestEngineRunStopsOnFailure(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{failTask: "t1", exitCode: 2}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))

	wf := &workflow.Workflow{
		Name: "fail-wf",
		Tasks: []workflow.Task{
			{ID: "t1", Runtime: workflow.RuntimePython, Script: "exit(2)"},
			{ID: "t2", Runtime: workflow.RuntimeJS, DependsOn: []string{"t1"}, Script: "console.log(2)"},
		},
	}

	runID, err := eng.Run(context.Background(), wf)
	if err == nil {
		t.Fatalf("expected error on failed task, got nil")
	}

	if len(mr.executed) != 1 || mr.executed[0] != "t1" {
		t.Fatalf("expected execution to stop after t1, executed: %v", mr.executed)
	}

	runRec, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if runRec.Status != db.StatusFailed {
		t.Fatalf("expected run status FAILED, got %s", runRec.Status)
	}

	taskRecs, err := store.ListTaskRuns(context.Background(), runID)
	if err != nil {
		t.Fatalf("list task runs: %v", err)
	}
	if len(taskRecs) != 1 || taskRecs[0].Status != db.StatusFailed || taskRecs[0].ExitCode.Int64 != 2 {
		t.Fatalf("unexpected task run records: %+v", taskRecs)
	}
}

func TestEngineInjectsBaseEnv(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))
	eng.SetEnv(map[string]string{
		"SHARED_SECRET": "top-secret",
		"ENV_NAME":      "dev",
	})

	wf := &workflow.Workflow{
		Name: "env-wf",
		Tasks: []workflow.Task{
			{
				ID:      "t1",
				Runtime: workflow.RuntimePython,
				Env: map[string]string{
					"ENV_NAME": "prod",
					"ALIAS":    "${SHARED_SECRET}",
				},
				Script: "print(1)",
			},
			{
				ID:        "t2",
				Runtime:   workflow.RuntimeJS,
				DependsOn: []string{"t1"},
				Script:    "console.log(2)",
			},
		},
	}

	if _, err := eng.Run(context.Background(), wf); err != nil {
		t.Fatalf("engine run failed: %v", err)
	}

	t1Env := mr.capturedEnvs["t1"]
	if t1Env["SHARED_SECRET"] != "top-secret" || t1Env["ENV_NAME"] != "prod" || t1Env["ALIAS"] != "top-secret" {
		t.Fatalf("unexpected t1 env: %+v", t1Env)
	}

	t2Env := mr.capturedEnvs["t2"]
	if t2Env["SHARED_SECRET"] != "top-secret" || t2Env["ENV_NAME"] != "dev" {
		t.Fatalf("unexpected t2 env: %+v", t2Env)
	}
}

func TestEngineMergesIncludesAndBaseDir(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))

	wf := &workflow.Workflow{
		Name:    "inc-wf",
		BaseDir: "/tmp/wfdir",
		Include: []string{"includes/common.py"},
		Tasks: []workflow.Task{
			{
				ID:      "t1",
				Runtime: workflow.RuntimePython,
				Include: []string{"includes/common.py", "includes/extra.py"},
				Script:  "print(1)",
			},
		},
	}

	if _, err := eng.Run(context.Background(), wf); err != nil {
		t.Fatalf("engine run failed: %v", err)
	}

	if mr.capturedBaseDirs["t1"] != "/tmp/wfdir" {
		t.Fatalf("expected BaseDir /tmp/wfdir, got %q", mr.capturedBaseDirs["t1"])
	}
	gotInc := mr.capturedIncludes["t1"]
	if len(gotInc) != 2 || gotInc[0] != "includes/common.py" || gotInc[1] != "includes/extra.py" {
		t.Fatalf("unexpected merged includes: %v", gotInc)
	}
}

type streamingMockRunner struct {
	startedCh chan struct{}
	releaseCh chan struct{}
}

func (s *streamingMockRunner) RunTask(ctx context.Context, runID, hostWorkspace string, task workflow.Task) (*runner.Result, error) {
	return s.RunTaskStream(ctx, runID, hostWorkspace, task, nil)
}

func (s *streamingMockRunner) RunTaskStream(_ context.Context, _ string, _ string, _ workflow.Task, onLog func(string)) (*runner.Result, error) {
	if onLog != nil {
		onLog("line 1 streaming\n")
	}
	close(s.startedCh)
	<-s.releaseCh
	if onLog != nil {
		onLog("line 1 streaming\nline 2 done\n")
	}
	return &runner.Result{ExitCode: 0, Logs: "line 1 streaming\nline 2 done\n"}, nil
}

func TestEngineStartAsyncAndLiveLogs(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	sr := &streamingMockRunner{
		startedCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
	eng := New(store, sr, filepath.Join(tmpDir, "workspaces"))

	wf := &workflow.Workflow{
		Name: "async-live-wf",
		Tasks: []workflow.Task{
			{ID: "t1", Runtime: workflow.RuntimePython, Script: "print(1)"},
		},
	}

	runID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("StartAsync failed: %v", err)
	}

	// Run record must already exist synchronously before background goroutine completes.
	rec, err := store.GetRun(context.Background(), runID)
	if err != nil || rec.Status != db.StatusRunning {
		t.Fatalf("expected immediate RUNNING record, got %+v, err=%v", rec, err)
	}

	<-sr.startedCh

	// Wait briefly for the 250ms log flusher to persist partial output while task is still running.
	deadline := time.Now().Add(2 * time.Second)
	flushed := false
	for time.Now().Before(deadline) {
		tasks, err := store.ListTaskRuns(context.Background(), runID)
		if err == nil && len(tasks) == 1 && tasks[0].Logs.String == "line 1 streaming\n" {
			flushed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(sr.releaseCh)

	if !flushed {
		t.Fatalf("expected live partial logs to flush while task was running")
	}

	if runErr := <-doneCh; runErr != nil {
		t.Fatalf("async run failed: %v", runErr)
	}

	finalRec, err := store.GetRun(context.Background(), runID)
	if err != nil || finalRec.Status != db.StatusSuccess {
		t.Fatalf("expected final SUCCESS status, got %+v, err=%v", finalRec, err)
	}
}

func TestEngineSubflowSuccessFailureAndCycles(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatalf("mkdir flows: %v", err)
	}

	childYAML := `name: child-flow
tasks:
  - id: child_task
    runtime: python
    script: print("child")
`
	parentYAML := `name: parent-flow
tasks:
  - id: call_child
    flow: child-flow
    env:
      SHARED: "overridden"
`
	if err := os.WriteFile(filepath.Join(flowsDir, "child.yaml"), []byte(childYAML), 0o644); err != nil {
		t.Fatalf("write child: %v", err)
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "parent.yaml"), []byte(parentYAML), 0o644); err != nil {
		t.Fatalf("write parent: %v", err)
	}

	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))
	eng.SetFlowsDir(flowsDir)
	eng.SetEnv(map[string]string{"SHARED": "base", "GLOBAL": "yes"})

	parentWF, err := workflow.ParseFile(filepath.Join(flowsDir, "parent.yaml"))
	if err != nil {
		t.Fatalf("parse parent: %v", err)
	}

	parentRunID, err := eng.Run(context.Background(), parentWF)
	if err != nil {
		t.Fatalf("parent run failed: %v", err)
	}
	eng.Wait()

	if mr.capturedEnvs["child_task"]["SHARED"] != "overridden" || mr.capturedEnvs["child_task"]["GLOBAL"] != "yes" {
		t.Fatalf("expected env propagation to child task, got %+v", mr.capturedEnvs["child_task"])
	}

	children, err := store.ListChildRuns(context.Background(), parentRunID)
	if err != nil || len(children) != 1 {
		t.Fatalf("expected 1 child run, got %+v, err=%v", children, err)
	}
	if children[0].ParentRunID.String != parentRunID || children[0].ParentTaskID.String != "call_child" || children[0].Status != db.StatusSuccess {
		t.Fatalf("unexpected child run record: %+v", children[0])
	}

	// Cycle detection: cyc-a -> cyc-b -> cyc-a.
	cycA := "name: cyc-a\ntasks:\n  - id: s1\n    flow: cyc-b\n"
	cycB := "name: cyc-b\ntasks:\n  - id: s1\n    flow: cyc-a\n"
	if err := os.WriteFile(filepath.Join(flowsDir, "cyc-a.yaml"), []byte(cycA), 0o644); err != nil {
		t.Fatalf("write cyc-a: %v", err)
	}
	if err := os.WriteFile(filepath.Join(flowsDir, "cyc-b.yaml"), []byte(cycB), 0o644); err != nil {
		t.Fatalf("write cyc-b: %v", err)
	}
	cycWF, err := workflow.ParseFile(filepath.Join(flowsDir, "cyc-a.yaml"))
	if err != nil {
		t.Fatalf("parse cyc-a: %v", err)
	}
	if _, err := eng.Run(context.Background(), cycWF); err == nil || !strings.Contains(err.Error(), "subflow cycle detected") {
		t.Fatalf("expected subflow cycle error, got %v", err)
	}
}

type blockingKillRunner struct {
	startedCh chan struct{}
	executed  []string
}

func (r *blockingKillRunner) RunTask(ctx context.Context, _ string, _ string, task workflow.Task) (*runner.Result, error) {
	r.executed = append(r.executed, task.ID)
	if task.ID == "wait_step" {
		close(r.startedCh)
		<-ctx.Done()
		return &runner.Result{ExitCode: -1, Logs: "partial log before kill"}, ctx.Err()
	}
	return &runner.Result{ExitCode: 0, Logs: "should not run"}, nil
}

func TestEngineKillActiveRun(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	br := &blockingKillRunner{startedCh: make(chan struct{})}
	eng := New(store, br, filepath.Join(tmpDir, "workspaces"))

	wf := &workflow.Workflow{
		Name: "killable-flow",
		Tasks: []workflow.Task{
			{ID: "wait_step", Runtime: workflow.RuntimePython, Script: "import time; time.sleep(10)"},
			{ID: "second_step", Runtime: workflow.RuntimePython, DependsOn: []string{"wait_step"}, Script: "print(2)"},
		},
	}

	runID, doneCh, err := eng.StartAsync(context.Background(), wf)
	if err != nil {
		t.Fatalf("StartAsync failed: %v", err)
	}

	select {
	case <-br.startedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for task to start")
	}

	if err := eng.Kill(runID); err != nil {
		t.Fatalf("Kill failed: %v", err)
	}

	select {
	case runErr := <-doneCh:
		if !errors.Is(runErr, ErrRunKilled) {
			t.Fatalf("expected ErrRunKilled, got %v", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for killed run to finish")
	}

	runRec, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRun failed: %v", err)
	}
	if runRec.Status != db.StatusKilled {
		t.Fatalf("expected run status %s, got %s", db.StatusKilled, runRec.Status)
	}

	tasks, err := store.ListTaskRuns(context.Background(), runID)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("expected 2 task_runs (wait_step killed, second_step skipped), got %d (err=%v)", len(tasks), err)
	}
	byID := make(map[string]db.TaskRunRecord, len(tasks))
	for _, tr := range tasks {
		byID[tr.TaskID] = tr
	}
	if byID["wait_step"].Status != db.StatusKilled {
		t.Fatalf("expected wait_step status %s, got %s", db.StatusKilled, byID["wait_step"].Status)
	}
	if byID["second_step"].Status != db.StatusSkipped {
		t.Fatalf("expected second_step status %s, got %s", db.StatusSkipped, byID["second_step"].Status)
	}
	if !strings.Contains(byID["wait_step"].Logs.String, "partial log before kill") || !strings.Contains(byID["wait_step"].Logs.String, "killed by user") {
		t.Fatalf("unexpected killed task logs: %q", byID["wait_step"].Logs.String)
	}
	if len(br.executed) != 1 || br.executed[0] != "wait_step" {
		t.Fatalf("expected only wait_step to execute, got %v", br.executed)
	}

	if err := eng.Kill(runID); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("expected ErrRunNotActive after completion, got %v", err)
	}
}

func TestEngineSubflowWaitFalseFailedChildAndDepthLimit(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatalf("mkdir flows: %v", err)
	}

	writeFlow := func(file, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(flowsDir, file), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", file, err)
		}
	}

	// 1) Failing child subflow fails parent.
	writeFlow("fail-child.yaml", "name: fail-child\ntasks:\n  - id: boom\n    runtime: python\n    script: raise SystemExit(2)\n")
	writeFlow("fail-parent.yaml", "name: fail-parent\ntasks:\n  - id: call_fail\n    flow: fail-child\n")

	// 2) Async wait: false subflow completes via eng.Wait().
	writeFlow("async-child.yaml", "name: async-child\ntasks:\n  - id: bg\n    runtime: python\n    script: print('bg')\n")
	writeFlow("async-parent.yaml", "name: async-parent\ntasks:\n  - id: fire\n    flow: async-child\n    wait: false\n")

	// 3) Subflow depth limit (> maxSubflowDepth).
	for i := 0; i <= maxSubflowDepth; i++ {
		if i == maxSubflowDepth {
			writeFlow(fmt.Sprintf("d%d.yaml", i), fmt.Sprintf("name: d%d\ntasks:\n  - id: leaf\n    runtime: python\n    script: print(1)\n", i))
		} else {
			writeFlow(fmt.Sprintf("d%d.yaml", i), fmt.Sprintf("name: d%d\ntasks:\n  - id: next\n    flow: d%d\n", i, i+1))
		}
	}

	store, err := db.Open(filepath.Join(tmpDir, "orchestrator.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer store.Close()

	mr := &mockRunner{failTask: "boom", exitCode: 2}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))
	eng.SetFlowsDir(flowsDir)
	eng.SetOutput(io.Discard, io.Discard)

	failParentWF, err := workflow.ParseFile(filepath.Join(flowsDir, "fail-parent.yaml"))
	if err != nil {
		t.Fatalf("parse fail-parent: %v", err)
	}
	failParentRunID, err := eng.Run(context.Background(), failParentWF)
	if err == nil {
		t.Fatalf("expected fail-parent to fail when child subflow fails")
	}
	rec, _ := store.GetRun(context.Background(), failParentRunID)
	if rec.Status != db.StatusFailed {
		t.Fatalf("expected FAILED status, got %s", rec.Status)
	}

	asyncParentWF, err := workflow.ParseFile(filepath.Join(flowsDir, "async-parent.yaml"))
	if err != nil {
		t.Fatalf("parse async-parent: %v", err)
	}
	asyncParentRunID, err := eng.Run(context.Background(), asyncParentWF)
	if err != nil {
		t.Fatalf("async-parent failed: %v", err)
	}
	eng.Wait()

	children, err := store.ListChildRuns(context.Background(), asyncParentRunID)
	if err != nil || len(children) != 1 || children[0].Status != db.StatusSuccess {
		t.Fatalf("expected 1 SUCCEEDED async child run, got %+v, err=%v", children, err)
	}

	d0WF, err := workflow.ParseFile(filepath.Join(flowsDir, "d0.yaml"))
	if err != nil {
		t.Fatalf("parse d0: %v", err)
	}
	if _, err := eng.Run(context.Background(), d0WF); err == nil || !strings.Contains(err.Error(), "subflow depth limit") {
		t.Fatalf("expected subflow depth limit error, got %v", err)
	}
}

func TestEnginePerRunEnvAndSubflowPropagation(t *testing.T) {
	tmpDir := t.TempDir()
	flowsDir := filepath.Join(tmpDir, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	childYAML := `name: child-env
tasks:
  - id: child_step
    runtime: python
    env:
      CHILD_EXP: "d=${TARGET_DATE}"
      TARGET_DATE: "child-default"
    script: print(1)
`
	if err := os.WriteFile(filepath.Join(flowsDir, "child.yaml"), []byte(childYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmpDir, "runenv.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mr := &mockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "workspaces"))
	eng.SetFlowsDir(flowsDir)
	eng.SetEnv(map[string]string{
		"BASE_KEY":    "from-dotenv",
		"TARGET_DATE": "dotenv-date",
	})

	parentWF := &workflow.Workflow{
		Name: "parent-env",
		Tasks: []workflow.Task{
			{
				ID:      "p_step",
				Runtime: workflow.RuntimePython,
				Env: map[string]string{
					"TARGET_DATE": "yaml-default",
					"DERIVED":     "prefix-${TARGET_DATE}",
				},
				Script: "print(1)",
			},
			{
				ID:        "sub_step",
				Runtime:   workflow.RuntimeSubflow,
				Flow:      "child-env",
				DependsOn: []string{"p_step"},
			},
		},
	}

	ctx := WithRunEnv(WithTriggeredBy(context.Background(), "tester"), map[string]string{
		"TARGET_DATE": "2026-11-20",
		"EXTRA":       "one-off",
	})
	if _, err := eng.Run(ctx, parentWF); err != nil {
		t.Fatalf("parentWF run failed: %v", err)
	}

	pEnv := mr.capturedEnvs["p_step"]
	if pEnv["BASE_KEY"] != "from-dotenv" || pEnv["TARGET_DATE"] != "2026-11-20" || pEnv["DERIVED"] != "prefix-2026-11-20" || pEnv["EXTRA"] != "one-off" {
		t.Fatalf("unexpected parent task env: %+v", pEnv)
	}

	cEnv := mr.capturedEnvs["child_step"]
	if cEnv["TARGET_DATE"] != "2026-11-20" || cEnv["CHILD_EXP"] != "d=2026-11-20" || cEnv["EXTRA"] != "one-off" {
		t.Fatalf("unexpected child subflow task env: %+v", cEnv)
	}
}

type advancedMockRunner struct {
	mu          sync.Mutex
	inFlight    int
	peak        int
	delay       time.Duration
	failUntil   map[string]int // taskID -> fail for first N attempts (negative = always fail)
	blockTasks  map[string]bool
	attempts    map[string]int
	executed    []string
	bothEntered chan struct{}
	barrierNeed int
	barrierSeen int
}

func (m *advancedMockRunner) RunTask(ctx context.Context, _ string, _ string, task workflow.Task) (*runner.Result, error) {
	m.mu.Lock()
	if m.attempts == nil {
		m.attempts = make(map[string]int)
	}
	m.attempts[task.ID]++
	attempt := m.attempts[task.ID]
	m.executed = append(m.executed, task.ID)
	m.inFlight++
	if m.inFlight > m.peak {
		m.peak = m.inFlight
	}
	shouldBarrier := m.bothEntered != nil && m.barrierNeed > 0 && task.ID != "root" && task.ID != "join"
	if shouldBarrier {
		m.barrierSeen++
		if m.barrierSeen == m.barrierNeed {
			close(m.bothEntered)
		}
	}
	delay := m.delay
	block := m.blockTasks[task.ID]
	failRule := m.failUntil[task.ID]
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.inFlight--
		m.mu.Unlock()
	}()

	if shouldBarrier {
		select {
		case <-m.bothEntered:
		case <-ctx.Done():
			return &runner.Result{ExitCode: -1, Logs: "canceled"}, ctx.Err()
		case <-time.After(2 * time.Second):
			return &runner.Result{ExitCode: 1, Logs: "parallel barrier timeout"}, nil
		}
	}
	if block {
		<-ctx.Done()
		return &runner.Result{ExitCode: -1, Logs: "blocked until canceled"}, ctx.Err()
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return &runner.Result{ExitCode: -1}, ctx.Err()
		}
	}

	if failRule < 0 || attempt <= failRule {
		return &runner.Result{ExitCode: 2, Logs: fmt.Sprintf("attempt %d failed\n", attempt)}, nil
	}
	return &runner.Result{ExitCode: 0, Logs: fmt.Sprintf("attempt %d ok\n", attempt)}, nil
}

func TestEngineParallelDAGAndConcurrency(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "parallel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// 1. Unlimited concurrency proves b1 & b2 execute simultaneously.
	mr := &advancedMockRunner{
		bothEntered: make(chan struct{}),
		barrierNeed: 2,
	}
	eng := New(store, mr, filepath.Join(tmpDir, "ws"))
	eng.SetOutput(io.Discard, io.Discard)

	wf := &workflow.Workflow{
		Name: "diamond",
		Tasks: []workflow.Task{
			{ID: "root", Runtime: workflow.RuntimePython, Script: "print('root')"},
			{ID: "b1", Runtime: workflow.RuntimePython, DependsOn: []string{"root"}, Script: "print('b1')"},
			{ID: "b2", Runtime: workflow.RuntimePython, DependsOn: []string{"root"}, Script: "print('b2')"},
			{ID: "join", Runtime: workflow.RuntimeJS, DependsOn: []string{"b1", "b2"}, Script: "console.log('join')"},
		},
	}
	if _, err := eng.Run(context.Background(), wf); err != nil {
		t.Fatalf("parallel diamond run failed: %v", err)
	}
	if mr.peak < 2 || mr.executed[0] != "root" || mr.executed[len(mr.executed)-1] != "join" {
		t.Fatalf("expected root first, parallel peak>=2, join last; got peak=%d order=%v", mr.peak, mr.executed)
	}

	// 2. Bounded concurrency=2 caps peak concurrency on 4 parallel branches.
	mr2 := &advancedMockRunner{delay: 30 * time.Millisecond}
	eng2 := New(store, mr2, filepath.Join(tmpDir, "ws2"))
	eng2.SetOutput(io.Discard, io.Discard)
	boundedWF := &workflow.Workflow{
		Name:        "bounded",
		Concurrency: 2,
		Tasks: []workflow.Task{
			{ID: "p1", Runtime: workflow.RuntimePython, Script: "print(1)"},
			{ID: "p2", Runtime: workflow.RuntimePython, Script: "print(2)"},
			{ID: "p3", Runtime: workflow.RuntimePython, Script: "print(3)"},
			{ID: "p4", Runtime: workflow.RuntimePython, Script: "print(4)"},
		},
	}
	if _, err := eng2.Run(context.Background(), boundedWF); err != nil {
		t.Fatalf("bounded run failed: %v", err)
	}
	if mr2.peak > 2 {
		t.Fatalf("expected concurrency <= 2, got peak=%d", mr2.peak)
	}
}

func TestEngineTaskTimeoutAndRetries(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "retries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// 1. Flaky task fails twice then succeeds on 3rd attempt.
	mr := &advancedMockRunner{failUntil: map[string]int{"flaky": 2}}
	eng := New(store, mr, filepath.Join(tmpDir, "ws"))
	eng.SetOutput(io.Discard, io.Discard)

	wf := &workflow.Workflow{
		Name: "retry-ok",
		Tasks: []workflow.Task{
			{ID: "flaky", Runtime: workflow.RuntimePython, Retries: 2, RetryDelay: "5ms", Script: "print(1)"},
		},
	}
	runID, err := eng.Run(context.Background(), wf)
	if err != nil {
		t.Fatalf("expected flaky task with retries=2 to succeed, got %v", err)
	}
	tasks, err := store.ListTaskRuns(context.Background(), runID)
	if err != nil || len(tasks) != 1 || tasks[0].Status != db.StatusSuccess {
		t.Fatalf("unexpected task record: %+v err=%v", tasks, err)
	}
	if !strings.Contains(tasks[0].Logs.String, "Retry attempt 2/3") || !strings.Contains(tasks[0].Logs.String, "Retry attempt 3/3") {
		t.Fatalf("expected retry headers in logs, got:\n%s", tasks[0].Logs.String)
	}

	// 2. Timeout fails cleanly after retry exhaustion.
	mrTO := &advancedMockRunner{blockTasks: map[string]bool{"hang": true}}
	engTO := New(store, mrTO, filepath.Join(tmpDir, "ws2"))
	engTO.SetOutput(io.Discard, io.Discard)
	wfTO := &workflow.Workflow{
		Name: "timeout-fail",
		Tasks: []workflow.Task{
			{ID: "hang", Runtime: workflow.RuntimePython, Timeout: "25ms", Retries: 1, Script: "import time; time.sleep(10)"},
		},
	}
	runTO, err := engTO.Run(context.Background(), wfTO)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if mrTO.attempts["hang"] != 2 {
		t.Fatalf("expected 2 attempts before failing, got %d", mrTO.attempts["hang"])
	}
	toTasks, _ := store.ListTaskRuns(context.Background(), runTO)
	if len(toTasks) != 1 || toTasks[0].Status != db.StatusFailed || !strings.Contains(toTasks[0].Logs.String, "timed out") {
		t.Fatalf("unexpected timed out task record: %+v", toTasks)
	}
}

func TestEngineWhenAndIfConditionalBranching(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "cond.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// 1. Success workflow: false `if:` skips task + downstream on_success, `when: always` still runs, `when: on_failure` is skipped.
	mr := &advancedMockRunner{}
	eng := New(store, mr, filepath.Join(tmpDir, "ws1"))
	eng.SetOutput(io.Discard, io.Discard)

	wfOK := &workflow.Workflow{
		Name: "cond-success",
		Tasks: []workflow.Task{
			{ID: "main", Runtime: workflow.RuntimePython, Script: "print(1)"},
			{ID: "opt", Runtime: workflow.RuntimePython, DependsOn: []string{"main"}, If: "${RUN_OPT} == 'yes'", Script: "print(2)"},
			{ID: "after_opt", Runtime: workflow.RuntimePython, DependsOn: []string{"opt"}, Script: "print(3)"},
			{ID: "cleanup_always", Runtime: workflow.RuntimePython, DependsOn: []string{"opt"}, When: workflow.WhenAlways, Script: "print(4)"},
			{ID: "global_fail", Runtime: workflow.RuntimePython, When: workflow.WhenOnFailure, Script: "print(5)"},
		},
	}
	runID1, err := eng.Run(WithRunEnv(context.Background(), map[string]string{"RUN_OPT": "no"}), wfOK)
	if err != nil {
		t.Fatalf("cond-success failed: %v", err)
	}
	recs1, _ := store.ListTaskRuns(context.Background(), runID1)
	byID1 := make(map[string]db.TaskRunRecord, len(recs1))
	for _, r := range recs1 {
		byID1[r.TaskID] = r
	}
	if byID1["main"].Status != db.StatusSuccess ||
		byID1["opt"].Status != db.StatusSkipped ||
		byID1["after_opt"].Status != db.StatusSkipped ||
		byID1["cleanup_always"].Status != db.StatusSuccess ||
		byID1["global_fail"].Status != db.StatusSkipped {
		t.Fatalf("unexpected statuses in cond-success: %+v", byID1)
	}

	// 2. Failing workflow triggers both dependency-scoped and global `when: on_failure` + `when: always`, while run remains FAILED.
	mrFail := &advancedMockRunner{failUntil: map[string]int{"boom": -1}}
	engFail := New(store, mrFail, filepath.Join(tmpDir, "ws2"))
	engFail.SetOutput(io.Discard, io.Discard)

	wfFail := &workflow.Workflow{
		Name: "cond-failure",
		Tasks: []workflow.Task{
			{ID: "boom", Runtime: workflow.RuntimePython, Script: "exit(2)"},
			{ID: "skipped_downstream", Runtime: workflow.RuntimePython, DependsOn: []string{"boom"}, Script: "print(1)"},
			{ID: "branch_recover", Runtime: workflow.RuntimePython, DependsOn: []string{"boom"}, When: workflow.WhenOnFailure, Script: "print(2)"},
			{ID: "always_after_boom", Runtime: workflow.RuntimePython, DependsOn: []string{"boom"}, When: workflow.WhenAlways, Script: "print(3)"},
			{ID: "global_alert", Runtime: workflow.RuntimePython, When: workflow.WhenOnFailure, Script: "print(4)"},
		},
	}
	runID2, err := engFail.Run(context.Background(), wfFail)
	if err == nil {
		t.Fatalf("expected cond-failure run to return error")
	}
	runRec2, _ := store.GetRun(context.Background(), runID2)
	if runRec2.Status != db.StatusFailed {
		t.Fatalf("expected FAILED workflow status, got %s", runRec2.Status)
	}
	recs2, _ := store.ListTaskRuns(context.Background(), runID2)
	byID2 := make(map[string]db.TaskRunRecord, len(recs2))
	for _, r := range recs2 {
		byID2[r.TaskID] = r
	}
	if byID2["boom"].Status != db.StatusFailed ||
		byID2["branch_recover"].Status != db.StatusSuccess ||
		byID2["always_after_boom"].Status != db.StatusSuccess ||
		byID2["global_alert"].Status != db.StatusSuccess {
		t.Fatalf("unexpected task statuses in cond-failure: %+v", byID2)
	}
	if _, executedDownstream := byID2["skipped_downstream"]; executedDownstream {
		t.Fatalf("downstream on_success task should not execute after upstream failure")
	}
}

type outputsMockRunner struct {
	mu           sync.Mutex
	capturedEnvs map[string]map[string]string
	attempts     map[string]int
	onTask       func(attempt int, hostWorkspace string, task workflow.Task) (*runner.Result, error)
}

func (m *outputsMockRunner) RunTask(_ context.Context, _ string, hostWorkspace string, task workflow.Task) (*runner.Result, error) {
	m.mu.Lock()
	if m.capturedEnvs == nil {
		m.capturedEnvs = make(map[string]map[string]string)
	}
	if m.attempts == nil {
		m.attempts = make(map[string]int)
	}
	m.attempts[task.ID]++
	attempt := m.attempts[task.ID]
	envCopy := make(map[string]string, len(task.Env))
	for k, v := range task.Env {
		envCopy[k] = v
	}
	m.capturedEnvs[task.ID] = envCopy
	m.mu.Unlock()

	if m.onTask != nil {
		return m.onTask(attempt, hostWorkspace, task)
	}
	return &runner.Result{ExitCode: 0}, nil
}

func TestEngineTaskOutputsEndToEndAndRetryValidation(t *testing.T) {
	tmpDir := t.TempDir()
	store, err := db.Open(filepath.Join(tmpDir, "outputs-engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	writeOutputsFn := func(rowCount int, writeFiles bool, staleRetryTest bool) func(int, string, workflow.Task) (*runner.Result, error) {
		return func(attempt int, hostWS string, task workflow.Task) (*runner.Result, error) {
			if task.ID == "extract" {
				outPath := task.Env[envOutputsFileKey]
				if !strings.HasPrefix(outPath, containerOutputsDir+"/") {
					return nil, fmt.Errorf("expected %s under %s, got %q", envOutputsFileKey, containerOutputsDir, outPath)
				}
				rel := strings.TrimPrefix(outPath, "/workspace/")
				hostOut := filepath.Join(hostWS, filepath.FromSlash(rel))

				if staleRetryTest && attempt == 1 {
					// On attempt 1 write valid output var, but forget the declared file so retry is triggered cleanly.
					_ = os.WriteFile(hostOut, []byte(`{"row_count": 999}`), 0o644)
					return &runner.Result{ExitCode: 0, Logs: "missing file on attempt 1\n"}, nil
				}
				if writeFiles {
					dataDir := filepath.Join(hostWS, "data")
					if err := os.MkdirAll(dataDir, 0o755); err != nil {
						return nil, err
					}
					if err := os.WriteFile(filepath.Join(dataDir, "orders.csv"), []byte("id,amount\n1,100\n"), 0o644); err != nil {
						return nil, err
					}
				}
				if err := os.WriteFile(hostOut, []byte(fmt.Sprintf(`{"row_count": %d}`, rowCount)), 0o644); err != nil {
					return nil, err
				}
			}
			if task.ID == "parallel_side" {
				outPath := task.Env[envOutputsFileKey]
				hostOut := filepath.Join(hostWS, filepath.FromSlash(strings.TrimPrefix(outPath, "/workspace/")))
				_ = os.WriteFile(hostOut, []byte(`{"side": "ok"}`), 0o644)
			}
			return &runner.Result{ExitCode: 0, Logs: "ok\n"}, nil
		}
	}

	buildWF := func(retries int) *workflow.Workflow {
		wf, err := workflow.Parse([]byte(fmt.Sprintf(`
name: orders-dag
tasks:
  - id: extract
    runtime: python
    retries: %d
    outputs:
      vars: [row_count]
      files:
        orders: /workspace/data/orders.csv
    script: print(1)
  - id: parallel_side
    runtime: python
    outputs:
      vars: [side]
    script: print(2)
  - id: transform
    runtime: python
    depends_on: [extract]
    env:
      INPUT_FILE: "{{ outputs.extract.files.orders }}"
    script: print(3)
  - id: notify
    runtime: python
    depends_on: [transform]
    if: "{{ outputs.extract.vars.row_count }} > 0"
    env:
      ROW_COUNT: "${outputs.extract.vars.row_count}"
    script: print(4)
`, retries)))
		if err != nil {
			t.Fatalf("Parse workflow: %v", err)
		}
		return wf
	}

	// 1. Retry case: attempt 1 fails output file check -> retry runs cleanly -> row_count=42 triggers transform & notify.
	mr1 := &outputsMockRunner{onTask: writeOutputsFn(42, true, true)}
	eng1 := New(store, mr1, filepath.Join(tmpDir, "ws1"))
	eng1.SetOutput(io.Discard, io.Discard)
	runID1, err := eng1.Run(context.Background(), buildWF(1))
	if err != nil {
		t.Fatalf("run 1 failed: %v", err)
	}
	if mr1.attempts["extract"] != 2 {
		t.Fatalf("expected 2 attempts for extract, got %d", mr1.attempts["extract"])
	}
	if got := mr1.capturedEnvs["transform"]["INPUT_FILE"]; got != "/workspace/data/orders.csv" {
		t.Fatalf("expected INPUT_FILE injected, got %q", got)
	}
	if got := mr1.capturedEnvs["notify"]["ROW_COUNT"]; got != "42" {
		t.Fatalf("expected ROW_COUNT=42 injected into notify, got %q", got)
	}
	if mr1.capturedEnvs["extract"][envOutputsFileKey] == mr1.capturedEnvs["parallel_side"][envOutputsFileKey] {
		t.Fatalf("expected isolated per-task outputs files")
	}

	recs1, _ := store.ListTaskRuns(context.Background(), runID1)
	byTask1 := make(map[string]db.TaskRunRecord, len(recs1))
	for _, r := range recs1 {
		byTask1[r.TaskID] = r
	}
	decoded := workflow.DecodeTaskOutputValues(byTask1["extract"].OutputsJSON.String)
	if decoded == nil || decoded.Vars["row_count"] != "42" || decoded.Files["orders"] != "/workspace/data/orders.csv" {
		t.Fatalf("unexpected persisted extract outputs: %+v raw=%q", decoded, byTask1["extract"].OutputsJSON.String)
	}

	// 2. Zero row_count skips notify cleanly while extract and transform succeed.
	mr2 := &outputsMockRunner{onTask: writeOutputsFn(0, true, false)}
	eng2 := New(store, mr2, filepath.Join(tmpDir, "ws2"))
	eng2.SetOutput(io.Discard, io.Discard)
	runID2, err := eng2.Run(context.Background(), buildWF(0))
	if err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}
	recs2, _ := store.ListTaskRuns(context.Background(), runID2)
	byTask2 := make(map[string]db.TaskRunRecord, len(recs2))
	for _, r := range recs2 {
		byTask2[r.TaskID] = r
	}
	if byTask2["transform"].Status != db.StatusSuccess || byTask2["notify"].Status != db.StatusSkipped {
		t.Fatalf("expected transform SUCCESS and notify SKIPPED when row_count=0, got transform=%s notify=%s",
			byTask2["transform"].Status, byTask2["notify"].Status)
	}

	// 3. Missing declared output var causes extract to fail even if container exit code is 0.
	mrFail := &outputsMockRunner{}
	engFail := New(store, mrFail, filepath.Join(tmpDir, "ws3"))
	engFail.SetOutput(io.Discard, io.Discard)
	if _, err := engFail.Run(context.Background(), buildWF(0)); err == nil || !strings.Contains(err.Error(), "did not produce declared output") {
		t.Fatalf("expected declared output error, got %v", err)
	}
}
