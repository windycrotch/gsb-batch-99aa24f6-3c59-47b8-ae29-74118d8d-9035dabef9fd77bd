package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"freud/internal/db"
	"freud/internal/env"
	"freud/internal/runner"
	"freud/internal/term"
	"freud/internal/workflow"
)

const (
	defaultWorkspacesDir = "workspaces"
	scriptsDirName       = ".scripts"
	logFlushInterval     = 250 * time.Millisecond
	maxSubflowDepth      = 10

	// defaultKillWaitTimeout bounds how long Kill waits for a canceled run and
	// its descendants to reach a terminal state before returning.
	defaultKillWaitTimeout = 5 * time.Second
	// killSettlePollInterval is the polling cadence used while waiting for a
	// killed run's subtree to unwind.
	killSettlePollInterval = 5 * time.Millisecond
	// killedAncestryRetention controls how long "this run subtree was killed"
	// markers are kept so that late-registering subflows cannot escape a kill.
	killedAncestryRetention = time.Hour
	// killedAncestryMaxEntries triggers pruning of stale kill markers.
	killedAncestryMaxEntries = 20000
)

var (
	// ErrRunNotActive is returned when Kill is called for a run that is no longer running.
	ErrRunNotActive = errors.New("run is not active")
	// ErrRunKilled is returned when a workflow run is stopped via Kill.
	ErrRunKilled = errors.New("workflow run killed")
)

// TaskRunner defines the execution backend for running a single workflow task.
type TaskRunner interface {
	RunTask(ctx context.Context, runID, hostWorkspace string, task workflow.Task) (*runner.Result, error)
}

// StreamingTaskRunner is an optional TaskRunner capability for real-time log streaming.
type StreamingTaskRunner interface {
	TaskRunner
	RunTaskStream(ctx context.Context, runID, hostWorkspace string, task workflow.Task, onLog func(string)) (*runner.Result, error)
}

// Engine orchestrates workflow execution, workspace management, and SQLite state tracking.
type Engine struct {
	store          *db.Store
	runner         TaskRunner
	workspacesBase string
	flowsDir       string
	baseEnv        map[string]string
	out            io.Writer
	errOut         io.Writer
	wg             sync.WaitGroup

	outMu      sync.Mutex
	runsMu     sync.Mutex
	activeRuns map[string]*activeRun

	// killedAncestry records, keyed by run ID, that a run belonged to a killed
	// subtree. It closes the race where a subflow is created but has not yet
	// been registered in activeRuns when its parent is killed: registration
	// consults these markers and cancels the new run immediately.
	killedMu       sync.Mutex
	killedAncestry map[string]time.Time
	killedLastPrune time.Time
}

type activeRun struct {
	cancel context.CancelFunc

	mu sync.Mutex
	// killed marks the run's subtree for cancellation. Guarded by mu.
	killed bool
	// killing is set while a Kill call owns the abort for this run, so
	// concurrent callers converge on one abort instead of racing. Guarded by mu.
	killing bool

	// done is closed once the run's goroutine has fully unwound (unregistered).
	done     chan struct{}
	children []string
}

// markKilled flags the run (and its descendants, recursively) as killed.
func (ar *activeRun) markKilled() {
	ar.mu.Lock()
	ar.killed = true
	ar.mu.Unlock()
}

func (ar *activeRun) isKilled() bool {
	ar.mu.Lock()
	killed := ar.killed
	ar.mu.Unlock()
	return killed
}

// beginKill atomically claims the abort for this run and reports whether a
// concurrent caller had already claimed it.
func (ar *activeRun) beginKill() (already bool) {
	ar.mu.Lock()
	already = ar.killing
	ar.killing = true
	ar.mu.Unlock()
	return already
}

type ctxKey string

const (
	triggeredByCtxKey ctxKey = "freud_triggered_by"
	runEnvCtxKey      ctxKey = "freud_run_env"
)

// WithTriggeredBy attaches the initiating user/source name (e.g. "admin", "cron", "tui") to ctx.
func WithTriggeredBy(ctx context.Context, actor string) context.Context {
	if strings.TrimSpace(actor) == "" {
		return ctx
	}
	return context.WithValue(ctx, triggeredByCtxKey, strings.TrimSpace(actor))
}

// TriggeredByFromContext extracts the initiating actor name from ctx, if any.
func TriggeredByFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(triggeredByCtxKey).(string); ok {
		return v
	}
	return ""
}

// WithRunEnv attaches per-run environment variable overrides to ctx.
func WithRunEnv(ctx context.Context, runEnv map[string]string) context.Context {
	if len(runEnv) == 0 {
		return ctx
	}
	return context.WithValue(ctx, runEnvCtxKey, cloneEnvMap(runEnv))
}

// RunEnvFromContext extracts a defensive copy of per-run environment overrides from ctx, if any.
func RunEnvFromContext(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	raw, ok := ctx.Value(runEnvCtxKey).(map[string]string)
	if !ok {
		return nil
	}
	return cloneEnvMap(raw)
}

func cloneEnvMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(src))
	for k, v := range src {
		cloned[k] = v
	}
	return cloned
}

type runOptions struct {
	baseEnv      map[string]string
	runEnv       map[string]string
	parentRunID  string
	parentTaskID string
	triggeredBy  string
	flowStack    []string
}

// New creates a workflow execution Engine.
func New(store *db.Store, taskRunner TaskRunner, workspacesBase string) *Engine {
	if workspacesBase == "" {
		workspacesBase = defaultWorkspacesDir
	}
	return &Engine{
		store:          store,
		runner:         taskRunner,
		workspacesBase: workspacesBase,
		out:            os.Stdout,
		errOut:         os.Stderr,
		activeRuns:     make(map[string]*activeRun),
		killedAncestry: make(map[string]time.Time),
	}
}

// SetOutput overrides stdout and stderr writers used for engine status logging.
func (e *Engine) SetOutput(out, errOut io.Writer) {
	e.outMu.Lock()
	defer e.outMu.Unlock()
	e.out = out
	e.errOut = errOut
}

func (e *Engine) stdoutUnlocked() io.Writer {
	if e.out != nil {
		return e.out
	}
	return os.Stdout
}

func (e *Engine) stderrUnlocked() io.Writer {
	if e.errOut != nil {
		return e.errOut
	}
	return os.Stderr
}

func (e *Engine) logOut(format string, args ...any) {
	e.outMu.Lock()
	defer e.outMu.Unlock()
	fmt.Fprintf(e.stdoutUnlocked(), format, args...)
}

func (e *Engine) logErr(format string, args ...any) {
	e.outMu.Lock()
	defer e.outMu.Unlock()
	fmt.Fprintf(e.stderrUnlocked(), format, args...)
}

func (e *Engine) outColor() bool {
	e.outMu.Lock()
	w := e.stdoutUnlocked()
	e.outMu.Unlock()
	return term.ColorEnabledWriter(w)
}

func (e *Engine) errColor() bool {
	e.outMu.Lock()
	w := e.stderrUnlocked()
	e.outMu.Unlock()
	return term.ColorEnabledWriter(w)
}

// SetEnv sets base environment variables (such as those loaded from .env) injected into every task.
func (e *Engine) SetEnv(baseEnv map[string]string) {
	e.baseEnv = baseEnv
}

// EnvKeys returns the sorted names of base environment variables configured for tasks (without values).
func (e *Engine) EnvKeys() []string {
	return env.SortedKeys(e.baseEnv)
}

// SetFlowsDir sets the directory used to resolve subflows referenced by `flow: <name>`.
func (e *Engine) SetFlowsDir(dir string) {
	e.flowsDir = dir
}

// Wait blocks until any fire-and-forget subflows (`wait: false`) complete.
func (e *Engine) Wait() {
	e.wg.Wait()
}

// Kill cancels a workflow run and any descendant subflows it spawned, and
// blocks until the whole subtree has reached a terminal state in the store.
// It is idempotent: repeated calls for a run that is already finishing or has
// already finished return ErrRunNotActive (wrapped) without failing.
func (e *Engine) Kill(runID string) error {
	if strings.TrimSpace(runID) == "" {
		return fmt.Errorf("%w: empty run id", ErrRunNotActive)
	}

	e.runsMu.Lock()
	root, ok := e.activeRuns[runID]
	if !ok {
		e.runsMu.Unlock()
		return fmt.Errorf("%w: %s", ErrRunNotActive, runID)
	}

	var (
		cancels   []context.CancelFunc
		waitSets  []<-chan struct{}
		subtree   []string
		visited   = make(map[string]bool)
	)
	var collect func(id string, ar *activeRun)
	collect = func(id string, ar *activeRun) {
		if visited[id] || ar == nil {
			return
		}
		visited[id] = true
		subtree = append(subtree, id)
		ar.markKilled()
		if ar.cancel != nil {
			cancels = append(cancels, ar.cancel)
		}
		if ar.done != nil {
			waitSets = append(waitSets, ar.done)
		}
		for _, childID := range ar.children {
			if child, exists := e.activeRuns[childID]; exists {
				collect(childID, child)
			}
		}
	}
	collect(runID, root)
	// Record the kill marker for the whole subtree so late-registering
	// subflows (created just before the kill but not yet registered) observe it.
	e.markKilledSubtreeLocked(visited)
	alreadyKilling := root.beginKill()
	e.runsMu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	if !alreadyKilling {
		// Abort the whole subtree in the store with a single recursive-CTE pass,
		// covering descendants created just before the kill but not yet registered.
		e.persistRunTreeKilled(runID)
	}

	e.waitSubtreeSettled(waitSets)

	if !alreadyKilling {
		// Final pass after unwinding: catch any descendant that appeared during the
		// settle window. Completed runs are never overwritten, and only the owning
		// caller sweeps so concurrent kills cannot contend on one SQLite connection.
		e.persistRunTreeKilled(runID)
	}
	return nil
}

// persistRunTreeKilled aborts the run and all its descendants in the store in a
// single recursive-CTE statement, preserving pre-abort task logs.
func (e *Engine) persistRunTreeKilled(runID string) {
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := e.store.AbortRunTree(dbCtx, runID, "\n[freud] Execution killed by user\n"); err != nil {
		e.logErr("%s %s: failed to abort run tree %s: %v\n",
			term.Tag(e.errColor(), "engine"), term.Status(e.errColor(), "Warning"), runID, err)
	}
}

// waitSubtreeSettled polls the given completion channels until all have closed
// or the bounded kill timeout elapses.
func (e *Engine) waitSubtreeSettled(doneChans []<-chan struct{}) {
	if len(doneChans) == 0 {
		return
	}
	deadline := time.NewTimer(defaultKillWaitTimeout)
	defer deadline.Stop()

	pending := make([]<-chan struct{}, len(doneChans))
	copy(pending, doneChans)
	for len(pending) > 0 {
		next := pending[:0]
		for _, ch := range pending {
			select {
			case <-ch:
			default:
				next = append(next, ch)
			}
		}
		pending = next
		if len(pending) == 0 {
			return
		}
		select {
		case <-deadline.C:
			return
		default:
		}
		time.Sleep(killSettlePollInterval)
	}
}

// markKilledSubtreeLocked records kill markers for every ID in the killed
// subtree. Caller must hold runsMu.
func (e *Engine) markKilledSubtreeLocked(ids map[string]bool) {
	now := time.Now()
	e.killedMu.Lock()
	defer e.killedMu.Unlock()
	if e.killedAncestry == nil {
		e.killedAncestry = make(map[string]time.Time)
	}
	for id := range ids {
		e.killedAncestry[id] = now
	}
	e.pruneKilledAncestryLocked(now)
}

// pruneKilledAncestryLocked drops stale markers so the map cannot grow without
// bounds over the lifetime of a long-running server.
func (e *Engine) pruneKilledAncestryLocked(now time.Time) {
	if len(e.killedAncestry) < killedAncestryMaxEntries && now.Sub(e.killedLastPrune) < killedAncestryRetention {
		return
	}
	e.killedLastPrune = now
	cutoff := now.Add(-killedAncestryRetention)
	for id, markedAt := range e.killedAncestry {
		if markedAt.Before(cutoff) {
			delete(e.killedAncestry, id)
		}
	}
}

// isKilledAncestry reports whether runID (or a parent that previously spawned
// it) was part of a killed subtree.
func (e *Engine) isKilledAncestry(runID string) bool {
	e.killedMu.Lock()
	defer e.killedMu.Unlock()
	_, ok := e.killedAncestry[runID]
	return ok
}

// registerActiveRun registers a run, wiring it to its parent's child list and
// honoring both an already-killed parent and kill markers recorded before this
// run was visible. It returns whether the run must be canceled immediately.
func (e *Engine) registerActiveRun(runID, parentRunID string, cancel context.CancelFunc) bool {
	ar := &activeRun{cancel: cancel, done: make(chan struct{})}

	e.runsMu.Lock()
	e.activeRuns[runID] = ar
	shouldCancelNow := false
	if parentRunID != "" {
		if parent, ok := e.activeRuns[parentRunID]; ok {
			parent.children = append(parent.children, runID)
			if parent.isKilled() {
				ar.markKilled()
				shouldCancelNow = true
			}
		}
	}
	e.runsMu.Unlock()

	// A subflow may be created after its parent was killed but before it
	// registered. The killedAncestry marker (recorded against the parent subtree
	// during Kill) closes that window even if the parent has already unregistered.
	if !shouldCancelNow {
		e.killedMu.Lock()
		_, selfKilled := e.killedAncestry[runID]
		parentKilled := false
		if parentRunID != "" {
			_, parentKilled = e.killedAncestry[parentRunID]
		}
		e.killedMu.Unlock()
		if selfKilled || parentKilled {
			ar.markKilled()
			shouldCancelNow = true
		}
	}

	if shouldCancelNow && cancel != nil {
		cancel()
	}
	if shouldCancelNow {
		e.markAncestry(runID)
	}
	return shouldCancelNow
}

// markAncestry records a killed marker for runID under killedMu.
func (e *Engine) markAncestry(runID string) {
	e.killedMu.Lock()
	if e.killedAncestry == nil {
		e.killedAncestry = make(map[string]time.Time)
	}
	e.killedAncestry[runID] = time.Now()
	e.killedMu.Unlock()
}

func (e *Engine) unregisterActiveRun(runID, parentRunID string) {
	e.runsMu.Lock()
	if ar, ok := e.activeRuns[runID]; ok {
		delete(e.activeRuns, runID)
		if ar.done != nil {
			close(ar.done)
		}
	}
	if parentRunID != "" {
		if parent, ok := e.activeRuns[parentRunID]; ok {
			filtered := parent.children[:0]
			for _, id := range parent.children {
				if id != runID {
					filtered = append(filtered, id)
				}
			}
			parent.children = filtered
		}
	}
	e.runsMu.Unlock()
}

func (e *Engine) isKilled(runID string) bool {
	e.runsMu.Lock()
	ar, ok := e.activeRuns[runID]
	e.runsMu.Unlock()
	if ok && ar.isKilled() {
		return true
	}
	return e.isKilledAncestry(runID)
}

// Run executes all tasks in the workflow in topological order and persists run metadata to SQLite.
func (e *Engine) Run(ctx context.Context, wf *workflow.Workflow) (string, error) {
	opts := e.newRunOptions(ctx, wf)
	runID, hostWorkspace, orderedTasks, err := e.prepareRun(ctx, wf, opts)
	if err != nil {
		return "", err
	}
	runCtx, cancel := context.WithCancel(ctx)
	e.registerActiveRun(runID, opts.parentRunID, cancel)
	defer func() {
		cancel()
		e.unregisterActiveRun(runID, opts.parentRunID)
	}()

	if err := e.executeRun(runCtx, runID, hostWorkspace, wf, orderedTasks, opts); err != nil {
		return runID, err
	}
	return runID, nil
}

// StartAsync validates the workflow, creates the run record synchronously, and executes tasks asynchronously.
// The returned channel receives the final execution error (or nil) once the run completes.
func (e *Engine) StartAsync(ctx context.Context, wf *workflow.Workflow) (string, <-chan error, error) {
	return e.startAsyncWithOptions(ctx, wf, e.newRunOptions(ctx, wf))
}

func (e *Engine) newRunOptions(ctx context.Context, wf *workflow.Workflow) runOptions {
	return runOptions{
		baseEnv:     e.baseEnv,
		runEnv:      RunEnvFromContext(ctx),
		triggeredBy: TriggeredByFromContext(ctx),
		flowStack:   []string{wf.Name},
	}
}

func (e *Engine) startAsyncWithOptions(ctx context.Context, wf *workflow.Workflow, opts runOptions) (string, <-chan error, error) {
	runID, hostWorkspace, orderedTasks, err := e.prepareRun(ctx, wf, opts)
	if err != nil {
		return "", nil, err
	}

	runCtx, cancel := context.WithCancel(ctx)
	e.registerActiveRun(runID, opts.parentRunID, cancel)

	doneCh := make(chan error, 1)
	go func() {
		defer cancel()
		defer e.unregisterActiveRun(runID, opts.parentRunID)
		var runErr error
		if e.isKilled(runID) {
			// Killed before the goroutine started: skip all task execution so
			// not-yet-started steps are never launched.
			runErr = e.finalizeKilledBeforeStart(runID, wf, orderedTasks)
		} else {
			runErr = e.executeRun(runCtx, runID, hostWorkspace, wf, orderedTasks, opts)
		}
		doneCh <- runErr
		close(doneCh)
	}()
	return runID, doneCh, nil
}

// finalizeKilledBeforeStart marks every task of a run that was killed before it
// began as skipped and persists the run as killed, without touching any runner.
func (e *Engine) finalizeKilledBeforeStart(runID string, wf *workflow.Workflow, orderedTasks []workflow.Task) error {
	for _, t := range orderedTasks {
		if err := e.recordSkippedTask(context.Background(), runID, t, "run killed before start"); err != nil {
			// Keep going; the run-level abort below is the important convergence.
			continue
		}
	}
	e.persistRunTreeKilled(runID)
	c := e.outColor()
	e.logOut("%s Workflow %s %s %s\n",
		term.Tag(c, "engine"),
		term.Key(c, fmt.Sprintf("%q", wf.Name)),
		term.Muted(c, fmt.Sprintf("(run_id=%s)", runID)),
		term.Status(c, "KILLED"),
	)
	return ErrRunKilled
}

func (e *Engine) prepareRun(ctx context.Context, wf *workflow.Workflow, opts runOptions) (string, string, []workflow.Task, error) {
	orderedTasks, err := wf.TopologicalOrder()
	if err != nil {
		return "", "", nil, fmt.Errorf("resolve execution order: %w", err)
	}

	runID, err := generateRunID()
	if err != nil {
		return "", "", nil, fmt.Errorf("generate run id: %w", err)
	}

	hostWorkspace := filepath.Join(e.workspacesBase, runID)
	scriptsDir := filepath.Join(hostWorkspace, scriptsDirName)
	if err := os.MkdirAll(scriptsDir, 0o755); err != nil {
		return "", "", nil, fmt.Errorf("create workspace directory %q: %w", scriptsDir, err)
	}

	defJSON := marshalWorkflowSnapshot(wf)
	if err := e.store.CreateRunFull(ctx, runID, wf.Name, defJSON, opts.parentRunID, opts.parentTaskID, opts.triggeredBy); err != nil {
		return "", "", nil, fmt.Errorf("record workflow run start: %w", err)
	}

	return runID, hostWorkspace, orderedTasks, nil
}

func (e *Engine) finishCanceledRun(runID, workflowName string, ctxErr error) error {
	if e.isKilled(runID) {
		c := e.outColor()
		e.persistRunTreeKilled(runID)
		e.logOut("%s Workflow %s %s %s\n",
			term.Tag(c, "engine"),
			term.Key(c, fmt.Sprintf("%q", workflowName)),
			term.Muted(c, fmt.Sprintf("(run_id=%s)", runID)),
			term.Status(c, "KILLED"),
		)
		return ErrRunKilled
	}
	e.markRunFailed(runID)
	if ctxErr != nil {
		return ctxErr
	}
	return context.Canceled
}

type runDefinitionSnapshot struct {
	Name  string            `json:"name"`
	Cron  string            `json:"cron,omitempty"`
	Tasks []taskDefSnapshot `json:"tasks"`
}

type taskDefSnapshot struct {
	ID        string   `json:"id"`
	Runtime   string   `json:"runtime"`
	Image     string   `json:"image,omitempty"`
	Flow      string   `json:"flow,omitempty"`
	DependsOn []string `json:"depends_on,omitempty"`
}

func marshalWorkflowSnapshot(wf *workflow.Workflow) string {
	snap := runDefinitionSnapshot{
		Name:  wf.Name,
		Cron:  wf.Cron,
		Tasks: make([]taskDefSnapshot, 0, len(wf.Tasks)),
	}
	for _, t := range wf.Tasks {
		snap.Tasks = append(snap.Tasks, taskDefSnapshot{
			ID:        t.ID,
			Runtime:   t.Runtime,
			Image:     t.Image,
			Flow:      t.Flow,
			DependsOn: t.DependsOn,
		})
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return ""
	}
	return string(data)
}

func mergeIncludes(workflowIncludes, taskIncludes []string) []string {
	if len(workflowIncludes) == 0 && len(taskIncludes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(workflowIncludes)+len(taskIncludes))
	merged := make([]string, 0, len(workflowIncludes)+len(taskIncludes))
	for _, p := range workflowIncludes {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	for _, p := range taskIncludes {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	return merged
}

func generateRunID() (string, error) {
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(buf)), nil
}
