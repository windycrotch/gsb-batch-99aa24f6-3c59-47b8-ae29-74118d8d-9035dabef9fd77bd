package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/attisvalentin/supacraft/internal/tenant"
)

const (
	MaxForeachIterations = 1000
	MaxCallDepth         = 10
	DefaultTimeout       = 30 * time.Second
)

// ErrResponseSent is a sentinel error indicating the response step has written the HTTP response.
var ErrResponseSent = errors.New("response sent")

// StepDeps bundles all dependencies needed by step executors.
type StepDeps struct {
	DBPool            tenant.Querier
	Schema            *tenant.Schema
	Config            *tenant.TenantConfig
	Mailer            Mailer
	Claims            *tenant.AuthClaims
	BypassSchemaFlags bool
	ResponseWriter    http.ResponseWriter
	MaxDepth          int
	CurrentDepth      int
	Functions         map[string]tenant.Function
	FunctionID        string
	FunctionName      string
	Timezone          *time.Location
	// InTransaction is set inside a transaction step; DBPool is then a *tenant.Tx.
	InTransaction bool

	// CapturedResponse holds the response data when executing in nested mode
	// (function.call). When ResponseWriter is nil, the response step stores
	// its data here instead of writing HTTP.
	CapturedResponse map[string]any

	// Settlement is set while a settlement's attempt body runs. Its steps use
	// it to reuse external side effects (idempotency keys, provider answers)
	// a previous attempt already committed instead of repeating them.
	Settlement *SettlementRun
	// StepIndex is the index of the step executing inside its list; a
	// settlement names per-step progress records by it (or the step assign
	// name) so the same http.request reuses its key across attempts even
	// through if/foreach wrappers.
	StepIndex int
	// StepPrefix namespaces StepIndex inside a function.call, whose steps
	// start again at 0.
	StepPrefix string
}

// Execute runs a pipeline function's steps sequentially.
func Execute(ctx context.Context, steps []tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps) error {
	for i, step := range steps {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("pipeline timed out at step %d", i)
		}

		// Remember the index for steps that name things by position (a
		// settlement's per-call ledger records). Nested lists track their own
		// index and restore this one when they return.
		prevIndex := deps.StepIndex
		deps.StepIndex = i
		err := executeStep(ctx, &step, pCtx, deps)
		deps.StepIndex = prevIndex
		if errors.Is(err, ErrResponseSent) {
			return ErrResponseSent
		}
		if err != nil {
			return fmt.Errorf("step %d (%s) failed: %w", i, step.Type, err)
		}
	}
	return nil
}

func executeStep(ctx context.Context, step *tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps) error {
	if deps.InTransaction && !StepAllowedInTransaction(step.Type) {
		return fmt.Errorf("%s is not allowed inside a transaction; move it after the transaction step", step.Type)
	}
	// A settlement's attempt body must leave the database as it was if it
	// fails: its writes belong to the commit steps, which run in one
	// transaction with the stored result. Validation rejects these shapes;
	// this is the runtime guard for configs that reached the engine another
	// way.
	if deps.Settlement != nil && !deps.InTransaction {
		switch step.Type {
		case "settlement":
			return fmt.Errorf("settlement cannot be nested inside a settlement attempt")
		case "db.insert", "db.update", "db.delete", "transaction":
			return fmt.Errorf("%s is not allowed in a settlement's attempt body; put the write in the settlement's commit steps", step.Type)
		case "email.send":
			return fmt.Errorf("email.send is not allowed in a settlement's attempt body; send it from the after steps")
		case "response":
			return fmt.Errorf("response is not allowed in a settlement's attempt body; set the settlement step's result instead")
		}
	}
	switch step.Type {
	case "db.select":
		return ExecuteDBSelect(ctx, step, pCtx, deps)
	case "db.aggregate":
		return ExecuteDBAggregate(ctx, step, pCtx, deps)
	case "db.insert":
		return ExecuteDBInsert(ctx, step, pCtx, deps)
	case "db.update":
		return ExecuteDBUpdate(ctx, step, pCtx, deps)
	case "db.delete":
		return ExecuteDBDelete(ctx, step, pCtx, deps)
	case "transaction":
		return ExecuteTransaction(ctx, step, pCtx, deps)
	case "try":
		return ExecuteTry(ctx, step, pCtx, deps)
	case "fail":
		return ExecuteFail(ctx, step, pCtx, deps)
	case "if":
		return ExecuteIf(ctx, step, pCtx, deps)
	case "foreach":
		return ExecuteForeach(ctx, step, pCtx, deps)
	case "set_variable":
		return ExecuteSetVariable(ctx, step, pCtx, deps)
	case "transform.sum":
		return ExecuteTransformSum(ctx, step, pCtx, deps)
	case "transform.count":
		return ExecuteTransformCount(ctx, step, pCtx, deps)
	case "transform.map":
		return ExecuteTransformMap(ctx, step, pCtx, deps)
	case "transform.filter":
		return ExecuteTransformFilter(ctx, step, pCtx, deps)
	case "transform.math":
		return ExecuteTransformMath(ctx, step, pCtx, deps)
	case "transform.datetime":
		return ExecuteTransformDatetime(ctx, step, pCtx, deps)
	case "response":
		return ExecuteResponse(ctx, step, pCtx, deps)
	case "function.call":
		return ExecuteFunctionCall(ctx, step, pCtx, deps)
	case "job.enqueue":
		return ExecuteJobEnqueue(ctx, step, pCtx, deps)
	case "settlement":
		return ExecuteSettlement(ctx, step, pCtx, deps)
	case "http.request":
		return ExecuteHTTPRequest(ctx, step, pCtx, deps)
	case "email.send":
		return ExecuteEmailSend(ctx, step, pCtx, deps)
	default:
		return fmt.Errorf("unknown step type: %s", step.Type)
	}
}
