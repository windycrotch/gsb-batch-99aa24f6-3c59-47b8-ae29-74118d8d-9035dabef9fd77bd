package store

import (
	"context"
	"time"
)

// Crash recovery for the tool-call lifecycle. A hard process stop can leave
// a call in a non-terminal lifecycle status (pending_approval | approved |
// running) and, when the result message had already been reserved, a role='tool'
// row still carrying the interruption fallback. The single state machine here
// closes every such call into an explainable terminal state at startup, so a
// reloaded history can never show a card spinning forever and later prompts
// can never replay a result whose call never finished.
//
// Terminal tool_calls.status values are: ok | error | denied. Every non-
// terminal status means "the process died while this call was in flight";
// the tool never produced a recorded outcome, so the honest verdict is an
// error card — denied is reserved for an actual user refusal.
//
// InterruptedResult is both the model-facing result and the card summary:
// history replay and the rendered card describe the same event.
const InterruptedResult = `{"error":"tool execution was interrupted"}`

// RecoveryReport counts what one startup recovery pass closed, so the
// operator log can say precisely what a crash left behind.
type RecoveryReport struct {
	// ToolCalls is the number of non-terminal tool_calls rows closed as
	// explainable errors.
	ToolCalls int64
	// ResultMessages is the number of reserved role='tool' rows finalized
	// alongside their call.
	ResultMessages int64
	// StreamingMessages is the number of assistant draft rows left in
	// 'streaming' and marked aborted.
	StreamingMessages int64
}

// SweepInterruptedToolCalls closes tool calls orphaned by a crash in ONE
// transaction:
//
//   - every tool_calls row left in a non-terminal status becomes status='error'
//     with the interruption result and a durable display card, plus finished_at;
//   - every role='tool' message reserved for such a call (matched by its
//     llm_call_id) is finalized with the same content, so an orphaned
//     reservation stops reading as an unanswered protocol row;
//   - streaming assistant rows are marked aborted, as SweepStreaming did —
//     one startup recovery pass, one transaction, one ordering.
//
// Because all statements run in a single transaction, the audit verdict, the
// result row and the round's terminal state become visible together: a reader
// cannot observe the card without its result or a result without its verdict.
func (d *DB) SweepInterruptedToolCalls(ctx context.Context) (RecoveryReport, error) {
	var rep RecoveryReport
	tx, err := d.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return rep, err
	}
	defer tx.Rollback()

	display := interruptedDisplay()
	now := time.Now().Unix()

	callRes, err := tx.ExecContext(ctx,
		`UPDATE tool_calls
		 SET status = 'error', result = ?, display = ?, finished_at = ?
		 WHERE status NOT IN ('ok', 'error', 'denied')`,
		InterruptedResult, display, now)
	if err != nil {
		return rep, err
	}
	rep.ToolCalls, _ = callRes.RowsAffected()

	// Finalize only reservations still carrying the interruption fallback.
	// A reservation whose content was replaced belongs to a call that already
	// finished and is never in a non-terminal status anyway, so the predicate
	// is belt-and-braces: it binds the message write to exactly the rows the
	// call update above touched.
	msgRes, err := tx.ExecContext(ctx,
		`UPDATE messages
		 SET status = 'complete'
		 WHERE role = 'tool'
		   AND content = ?
		   AND tool_call_id IN (
		     SELECT llm_call_id FROM tool_calls
		     WHERE status = 'error' AND result = ? AND finished_at = ?
		   )`,
		InterruptedResult, InterruptedResult, now)
	if err != nil {
		return rep, err
	}
	rep.ResultMessages, _ = msgRes.RowsAffected()

	streamRes, err := tx.ExecContext(ctx,
		`UPDATE messages SET status = 'aborted' WHERE status = 'streaming'`)
	if err != nil {
		return rep, err
	}
	rep.StreamingMessages, _ = streamRes.RowsAffected()

	if err := tx.Commit(); err != nil {
		return rep, err
	}
	return rep, nil
}

// interruptedDisplay renders the card payload both views converge on. It is
// built from the same Card shape ClampCard produces, but without importing
// internal/tools (store must stay below the tool layer); the JSON is tiny and
// fixed, so marshalling it directly cannot exceed the display budget.
func interruptedDisplay() string {
	// {"summary":"tool execution was interrupted","data":null}
	return `{"summary":"tool execution was interrupted","data":null}`
}
