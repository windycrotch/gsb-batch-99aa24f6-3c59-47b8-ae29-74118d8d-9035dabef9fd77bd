package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/attisvalentin/supacraft/internal/tenant"
	"github.com/google/uuid"
)

// Settlement timing defaults. The whole point is to bound work: a slow
// gateway must fail the attempt in seconds instead of pinning the request for
// the old 30s pipeline timeout.
const (
	// defaultSettlementLease bounds one attempt. A later request may take the
	// key over once the lease ran out, so an owner that died mid-attempt does
	// not leave the order stuck.
	defaultSettlementLease = 30 * time.Second
	// defaultSettlementWait is how long a request that lost the race waits for
	// the owner before answering 503 "settlement in progress".
	defaultSettlementWait = 5 * time.Second
	// settlementPoll is how often a waiting request reads the ledger. Each
	// read is a short statement that never holds the single pool connection
	// across the gateway call.
	settlementPoll = 20 * time.Millisecond
	// settlementMargin keeps a waiter from polling right up to its deadline.
	settlementMargin = 100 * time.Millisecond
	// maxSettlementSeconds caps lease/wait/deadline configuration.
	maxSettlementSeconds = 600
)

// ErrSettlementInProgress tells the HTTP entry that another request is still
// advancing the same order. The handler answers 503 with a Retry-After hint;
// the client retry either replays the winner's result or takes over after a
// failure. It is wrapped by Execute, so callers use errors.Is.
var ErrSettlementInProgress = errors.New("settlement is still in progress")

// SettlementRun carries one attempt's durable progress into the steps it
// runs. The http.request step uses it to mint a stable idempotency key and to
// replay a provider answer a previous attempt already committed, so a
// takeover never charges or submits the payment twice.
type SettlementRun struct {
	db       *tenant.DB
	key      string
	attempt  int
	progress map[string]any
}

func newSettlementRun(db *tenant.DB, key string, attempt int, prior map[string]any) *SettlementRun {
	if prior == nil {
		prior = map[string]any{}
	}
	return &SettlementRun{db: db, key: key, attempt: attempt, progress: prior}
}

// Progress returns the recorded progress (used by tests and recovery tooling).
func (r *SettlementRun) Progress() map[string]any {
	if r == nil {
		return nil
	}
	return r.progress
}

// record stores name=value in memory and durably. The ledger write is
// detached from the request context so it lands even when the client just
// disconnected; losing the record would let a takeover repeat a paid call.
func (r *SettlementRun) record(ctx context.Context, name, value string) error {
	if r == nil || r.db == nil {
		return nil
	}
	if r.progress == nil {
		r.progress = map[string]any{}
	}
	r.progress[name] = value
	writeCtx := context.WithoutCancel(ctx)
	if err := tenant.RecordSettlementProgress(writeCtx, r.db, r.key, r.attempt, r.progress); err != nil {
		return fmt.Errorf("settlement: record progress %q: %w", name, err)
	}
	return nil
}

// PrepareHTTP returns the Idempotency-Key for an http.request step and, when
// this settlement already received that exact request's answer, the recorded
// response JSON. The fingerprint guards the key: a key minted for a different
// request (a branch difference between attempts) is never reused.
func (r *SettlementRun) PrepareHTTP(ctx context.Context, name, fingerprint string) (key string, recorded []byte, err error) {
	if r == nil {
		return "", nil, nil
	}
	base := "call:" + name + ":"
	key, _ = r.progress[base+"key"].(string)
	requestFP, _ := r.progress[base+"request"].(string)
	if key == "" || requestFP != fingerprint {
		key = uuid.NewString()
		if err := r.record(ctx, base+"key", key); err != nil {
			return "", nil, err
		}
		if err := r.record(ctx, base+"request", fingerprint); err != nil {
			return "", nil, err
		}
		// A freshly minted key has no recorded answer; any old answer
		// belonged to a different request fingerprint.
		return key, nil, nil
	}
	if stored, ok := r.progress[base+"response"].(string); ok && stored != "" {
		return key, []byte(stored), nil
	}
	return key, nil, nil
}

// RecordHTTP stores the answer of an http.request step so a takeover replays
// it instead of asking the gateway again.
func (r *SettlementRun) RecordHTTP(ctx context.Context, name string, response map[string]any) error {
	if r == nil {
		return nil
	}
	data, err := json.Marshal(response)
	if err != nil {
		// An unencodable answer is simply not replayable; the idempotency
		// key still makes a repeat safe at the provider.
		return nil
	}
	return r.record(ctx, "call:"+name+":response", string(data))
}

// ExecuteSettlement runs an idempotent, single-flight block keyed by
// step.Key (normally the order id). See the package/contract documentation
// for the full protocol.
func ExecuteSettlement(ctx context.Context, step *tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps) error {
	key, err := resolveStringValue(step.Key, pCtx)
	if err != nil {
		return fmt.Errorf("settlement: resolve key: %w", err)
	}
	if key == "" {
		return fmt.Errorf("settlement: key resolved to an empty string")
	}
	db, ok := deps.DBPool.(*tenant.DB)
	if !ok || deps.InTransaction {
		return fmt.Errorf("settlement: must run outside a transaction step")
	}

	lease, err := settlementSeconds(step.Lease, "lease", int(defaultSettlementLease/time.Second), pCtx)
	if err != nil {
		return fmt.Errorf("settlement: %w", err)
	}
	if lease <= 0 {
		return fmt.Errorf("settlement: lease must be positive")
	}
	wait, err := settlementSeconds(step.Wait, "wait", int(defaultSettlementWait/time.Second), pCtx)
	if err != nil {
		return fmt.Errorf("settlement: %w", err)
	}
	if wait > lease {
		// Nobody can legitimately own the key longer than its lease.
		wait = lease
	}
	deadline, err := settlementSeconds(step.Deadline, "deadline", 0, pCtx)
	if err != nil {
		return fmt.Errorf("settlement: %w", err)
	}

	for {
		claim, won, err := tenant.ClaimSettlement(ctx, db, key, lease)
		if err != nil {
			return fmt.Errorf("settlement: claim key %q: %w", key, err)
		}
		if won {
			return runSettlementAttempt(ctx, db, key, claim.Attempts, claim.Progress, lease, deadline, step, pCtx, deps)
		}

		result, takeover, waitErr := awaitSettlement(ctx, db, key, claim, wait)
		if waitErr != nil {
			return waitErr
		}
		if result != nil {
			return replaySettlement(result, deps)
		}
		if takeover {
			// The owner failed or its lease ran out: take the key over.
			continue
		}
		return ErrSettlementInProgress
	}
}

// awaitSettlement waits for another request's attempt. It returns
// (result, false, nil) once the attempt succeeded, (nil, true, nil) when it
// failed or vanished (the caller should take over), and
// (nil, false, ErrSettlementInProgress) when it is still running when the
// wait budget is exhausted.
func awaitSettlement(ctx context.Context, db *tenant.DB, key string, seen tenant.Settlement, wait time.Duration) (map[string]any, bool, error) {
	if seen.State == tenant.SettlementSucceeded && seen.Result != nil {
		return seen.Result, false, nil
	}
	deadline := time.Now().Add(wait)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	ticker := time.NewTicker(settlementPoll)
	defer ticker.Stop()
	for {
		cur, found, err := tenant.ReadSettlement(ctx, db, key)
		if err != nil {
			return nil, false, fmt.Errorf("settlement: read key %q: %w", key, err)
		}
		switch {
		case !found:
			return nil, true, nil
		case cur.State == tenant.SettlementSucceeded:
			return cur.Result, false, nil
		case cur.State != tenant.SettlementRunning:
			return nil, true, nil
		}
		if !time.Now().Before(deadline.Add(-settlementMargin)) {
			return nil, false, ErrSettlementInProgress
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-ticker.C:
		}
	}
}

// runSettlementAttempt owns key for one attempt: runs the read/External
// body, then atomically commits the business writes with the result, or
// releases the lease on failure/cancellation.
func runSettlementAttempt(
	ctx context.Context,
	db *tenant.DB,
	key string,
	attempt int,
	prior map[string]any,
	lease time.Duration,
	deadline time.Duration,
	step *tenant.FunctionStep,
	pCtx *PipelineContext,
	deps *StepDeps,
) error {
	run := newSettlementRun(db, key, attempt, prior)

	// The body gets its own deadline on top of the request deadline; the
	// request's own cancellation (client disconnect) still applies.
	bodyCtx := ctx
	var bodyCancel context.CancelFunc
	if deadline > 0 {
		bodyCtx, bodyCancel = context.WithTimeout(ctx, deadline)
		defer bodyCancel()
	}

	// Keep the lease alive while the body runs so a slow gateway cannot let
	// another request take over while this attempt is still working. The
	// renewer is stopped before the commit: the commit transaction needs the
	// pool's single connection.
	stopRenew := make(chan struct{})
	renewDone := make(chan struct{})
	go renewSettlementLease(bodyCtx, db, key, attempt, lease, stopRenew, renewDone)
	var stopOnce sync.Once
	stopRenewing := func() {
		stopOnce.Do(func() {
			close(stopRenew)
			<-renewDone
		})
	}
	defer stopRenewing()

	bodyDeps := *deps
	bodyDeps.Settlement = run
	bodyDeps.CurrentDepth = deps.CurrentDepth + 1

	runErr := Execute(bodyCtx, step.SubSteps, pCtx, &bodyDeps)
	stopRenewing()
	if errors.Is(runErr, ErrResponseSent) {
		// A response in the body would answer before the commit is known;
		// validation rejects it, so reaching this is a configuration bug.
		runErr = fmt.Errorf("settlement: a response step is not allowed in the attempt body; set the step's result instead")
	}

	// Bookkeeping must land even when the request was cancelled (client
	// disconnect, server shutdown); context.WithoutCancel detaches it.
	base := context.WithoutCancel(ctx)

	switch {
	case runErr == nil:
		result, commitErr := commitSettlement(base, db, key, attempt, step, pCtx, &bodyDeps)
		if commitErr != nil {
			return commitErr
		}
		runAfterSteps(base, step.After, pCtx, &bodyDeps) // best-effort receipts
		return replaySettlement(result, deps)
	case ctx.Err() != nil:
		// The client went away (or the request deadline fired). Release the
		// lease immediately; any payment already recorded in progress is
		// reused by the next attempt. No business write exists yet: all
		// table writes live in the commit phase.
		_ = tenant.FailSettlement(base, db, key, attempt, "cancelled: "+ctx.Err().Error())
		return fmt.Errorf("settlement: attempt cancelled: %w", ctx.Err())
	default:
		_ = tenant.FailSettlement(base, db, key, attempt, firstSettlementLine(runErr.Error()))
		return runErr
	}
}

// renewSettlementLease extends the lease until stop closes or the body context
// ends. A lost lease (a takeover happened) makes the renewer return; the
// owner's later commit fails the attempt check and cannot overwrite the new
// owner's outcome.
func renewSettlementLease(ctx context.Context, db *tenant.DB, key string, attempt int, lease time.Duration, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	every := lease / 3
	if every < 200*time.Millisecond {
		every = 200 * time.Millisecond
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			writeCtx := context.WithoutCancel(ctx)
			held, err := tenant.RenewSettlementLease(writeCtx, db, key, attempt, lease)
			if err != nil || !held {
				// A transient ledger error is retried on the next tick; if
				// the lease was lost there is nothing more to renew.
				if err == nil && !held {
					return
				}
			}
		}
	}
}

// commitSettlement runs the Commit steps and records the result in one
// transaction: the order/stock writes exist exactly when the result does, so
// a crash between them is impossible. Any error rolls the whole transaction
// back and releases the key, leaving the database exactly as the attempt
// started.
func commitSettlement(
	ctx context.Context,
	db *tenant.DB,
	key string,
	attempt int,
	step *tenant.FunctionStep,
	pCtx *PipelineContext,
	deps *StepDeps,
) (map[string]any, error) {
	status := step.StatusCode
	if status == 0 {
		status = http.StatusOK
	}
	resolved, err := ResolveMap(step.Result, pCtx)
	if err != nil {
		_ = tenant.FailSettlement(ctx, db, key, attempt, "resolve result: "+firstSettlementLine(err.Error()))
		return nil, fmt.Errorf("settlement: resolve result: %w", err)
	}
	if resolved == nil {
		resolved = map[string]any{}
	}
	resolved["__status"] = float64(status)

	tx, err := db.Begin(ctx)
	if err != nil {
		_ = tenant.FailSettlement(ctx, db, key, attempt, "begin transaction: "+firstSettlementLine(err.Error()))
		return nil, fmt.Errorf("settlement: begin transaction: %w", err)
	}
	finished := false
	rollbackOnly := func() {
		if !finished {
			_ = tx.Rollback()
			finished = true
		}
	}
	defer rollbackOnly()

	// Re-assert ownership inside the commit transaction before any business
	// write: a lease that expired during the external body may have been
	// taken over by another attempt, whose outcome must not be overwritten
	// by this stale attempt's stock/order writes (hazard I3).
	if err := tenant.CheckSettlementOwnership(ctx, tx, key, attempt); err != nil {
		rollbackOnly()
		return nil, fmt.Errorf("settlement: commit aborted: %w", err)
	}
	if err := executeCommitSteps(ctx, step.Commit, pCtx, deps, tx); err != nil {
		rollbackOnly()
		_ = tenant.FailSettlement(ctx, db, key, attempt, "commit steps: "+firstSettlementLine(err.Error()))
		return nil, fmt.Errorf("settlement: commit: %w", err)
	}
	if err := tenant.CommitSettlement(ctx, tx, key, attempt, resolved); err != nil {
		rollbackOnly()
		_ = tenant.FailSettlement(ctx, db, key, attempt, "record result: "+firstSettlementLine(err.Error()))
		return nil, fmt.Errorf("settlement: record result: %w", err)
	}
	if err := tx.Commit(); err != nil {
		finished = true // the transaction is over either way
		_ = tenant.FailSettlement(ctx, db, key, attempt, "commit transaction: "+firstSettlementLine(err.Error()))
		return nil, fmt.Errorf("settlement: commit transaction: %w", err)
	}
	finished = true
	return resolved, nil
}

// executeCommitSteps runs the commit steps on tx. Only steps a rollback can
// undo are allowed: an external call or email here would escape the
// transaction and leave side effects behind when the commit fails.
func executeCommitSteps(ctx context.Context, steps []tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps, tx tenant.Querier) error {
	txDeps := *deps
	txDeps.DBPool = tx
	txDeps.InTransaction = true
	txDeps.Settlement = nil
	for i := range steps {
		step := &steps[i]
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("commit timed out at step %d: %w", i, err)
		}
		if !StepAllowedInTransaction(step.Type) {
			return fmt.Errorf("commit step %d (%s) is not allowed: it cannot be rolled back", i, step.Type)
		}
		if step.Type == "settlement" {
			return fmt.Errorf("commit step %d: settlement cannot nest inside a settlement", i)
		}
		txDeps.StepIndex = i
		if err := executeStep(ctx, step, pCtx, &txDeps); err != nil {
			if errors.Is(err, ErrResponseSent) {
				return fmt.Errorf("commit step %d (%s): a response cannot be sent before the commit", i, step.Type)
			}
			return fmt.Errorf("commit step %d (%s) failed: %w", i, step.Type, err)
		}
	}
	return nil
}

// runAfterSteps runs the receipt steps once the commit succeeded. Their
// failure is swallowed: the order is settled and a receipt that could not be
// sent must not turn a successful settlement into an error. External work
// that must not be repeated or atomic with the commit belongs here.
func runAfterSteps(ctx context.Context, steps []tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps) {
	if len(steps) == 0 {
		return
	}
	afterDeps := *deps
	afterDeps.Settlement = nil
	afterDeps.ResponseWriter = nil // a response is meaningless here and rejected by validation
	_ = Execute(ctx, steps, pCtx, &afterDeps)
}

// replaySettlement answers with the stored result of a succeeded attempt,
// exactly as the winner's response would have been. With no ResponseWriter
// (in-process/test execution) the body is parked in CapturedResponse and
// ErrResponseSent signals the engine that the settlement produced the answer.
func replaySettlement(result map[string]any, deps *StepDeps) error {
	status := http.StatusOK
	switch v := result["__status"].(type) {
	case float64:
		status = int(v)
	case int:
		status = v
	case int64:
		status = int(v)
	}
	body := make(map[string]any, len(result))
	for k, v := range result {
		if k != "__status" {
			body[k] = v
		}
	}
	if deps == nil || deps.ResponseWriter == nil {
		if deps != nil {
			deps.CapturedResponse = body
		}
		return ErrResponseSent
	}
	deps.ResponseWriter.Header().Set("Content-Type", "application/json")
	deps.ResponseWriter.WriteHeader(status)
	if err := json.NewEncoder(deps.ResponseWriter).Encode(body); err != nil {
		return fmt.Errorf("settlement: encode replayed result: %w", err)
	}
	return ErrResponseSent
}

// settlementCallName names an http.request step inside a settlement progress
// ledger: its assign name when present (stable and readable), otherwise its
// position in the step list.
func settlementCallName(deps *StepDeps, step *tenant.FunctionStep) string {
	if step != nil && step.Assign != "" {
		return step.Assign
	}
	if deps != nil {
		return strconv.Itoa(deps.StepIndex)
	}
	return "0"
}

// settlementSeconds resolves a seconds field (a number or a {{template}}) to
// a duration. A negative/unset value falls back to dfltSeconds; values above
// maxSettlementSeconds are rejected.
func settlementSeconds(v any, name string, dfltSeconds int, pCtx *PipelineContext) (time.Duration, error) {
	n, err := resolveCount(v, name, pCtx)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		n = dfltSeconds
	}
	if n > maxSettlementSeconds {
		return 0, fmt.Errorf("%s must be at most %d seconds", name, maxSettlementSeconds)
	}
	return time.Duration(n) * time.Second, nil
}

func firstSettlementLine(s string) string {
	for i, r := range s {
		if r == '\n' || i > 200 {
			return s[:i]
		}
	}
	return s
}
