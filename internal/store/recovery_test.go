package store

import (
	"context"
	"testing"
)

// A hard process stop between result reservation and finalization must leave
// an explainable TERMINAL state after the startup sweep, never a card that
// spins forever or an orphan protocol row. The audit row, its reserved tool
// message and the streaming draft are all closed in one transaction.
func TestSweepInterruptedToolCallsClosesWholeLifecycle(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	u := mkUser("recovery@test.io")
	if err := db.CreateUser(ctx, u); err != nil {
		t.Fatal(err)
	}
	c := mkConv(t, db, u.ID, "recover")

	// Round 1: a call parked in pending_approval, no result reserved yet.
	assistant1 := &Message{ConversationID: c.ID, Role: "assistant", Status: "streaming", GenerationID: "g1"}
	if err := db.AddMessage(ctx, u.ID, assistant1); err != nil {
		t.Fatal(err)
	}
	pending := &ToolCall{MessageID: assistant1.ID, LLMCallID: "call-pending", Tool: "code_run",
		Arguments: `{"script":"ls"}`, Status: "pending_approval"}
	if err := db.AddToolCall(ctx, pending); err != nil {
		t.Fatal(err)
	}

	// Round 2: a running call whose result message was already reserved with
	// the interruption fallback — the exact "reserved but unfinished" window.
	assistant2 := &Message{ConversationID: c.ID, Role: "assistant", Status: "streaming", GenerationID: "g1"}
	if err := db.AddMessage(ctx, u.ID, assistant2); err != nil {
		t.Fatal(err)
	}
	running := &ToolCall{MessageID: assistant2.ID, LLMCallID: "call-running", Tool: "fs_write",
		Arguments: `{}`, Status: "running"}
	if err := db.AddToolCall(ctx, running); err != nil {
		t.Fatal(err)
	}
	reserved := &Message{ConversationID: c.ID, Role: "tool", ToolCallID: running.LLMCallID,
		Content: InterruptedResult, Status: "complete", GenerationID: "g1"}
	if err := db.AddMessage(ctx, u.ID, reserved); err != nil {
		t.Fatal(err)
	}

	// A finished call and a denied call must be untouched by the sweep.
	assistant3 := &Message{ConversationID: c.ID, Role: "assistant", Status: "complete", GenerationID: "g0"}
	if err := db.AddMessage(ctx, u.ID, assistant3); err != nil {
		t.Fatal(err)
	}
	okCall := &ToolCall{MessageID: assistant3.ID, LLMCallID: "call-ok", Tool: "fs_read",
		Arguments: `{}`, Status: "ok", Result: `{"ok":true}`, Display: `{"summary":"done"}`}
	deniedCall := &ToolCall{MessageID: assistant3.ID, LLMCallID: "call-denied", Tool: "fs_delete",
		Arguments: `{}`, Status: "denied", Display: `{"summary":"denied"}`}
	if err := db.AddToolCall(ctx, okCall); err != nil {
		t.Fatal(err)
	}
	if err := db.AddToolCall(ctx, deniedCall); err != nil {
		t.Fatal(err)
	}

	rep, err := db.SweepInterruptedToolCalls(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if rep.ToolCalls != 2 {
		t.Errorf("recovered tool calls = %d, want 2", rep.ToolCalls)
	}
	if rep.ResultMessages != 1 {
		t.Errorf("finalized reserved messages = %d, want 1", rep.ResultMessages)
	}
	if rep.StreamingMessages != 2 {
		t.Errorf("aborted streaming messages = %d, want 2", rep.StreamingMessages)
	}

	statusOf := func(id string) string {
		var s string
		if err := db.sqlDB.QueryRow(`SELECT status FROM tool_calls WHERE id = ?`, id).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, id := range []string{pending.ID, running.ID} {
		if got := statusOf(id); got != "error" {
			t.Errorf("call %s status = %q, want error", id, got)
		}
	}
	if got := statusOf(okCall.ID); got != "ok" {
		t.Errorf("finished call mutated to %q", got)
	}
	if got := statusOf(deniedCall.ID); got != "denied" {
		t.Errorf("denied call mutated to %q", got)
	}

	// The reserved tool row now pairs with the recovered call and carries the
	// explainable interruption content — replayable, not an orphan.
	var content, msgStatus string
	if err := db.sqlDB.QueryRow(
		`SELECT content, status FROM messages WHERE id = ?`, reserved.ID).
		Scan(&content, &msgStatus); err != nil {
		t.Fatal(err)
	}
	if content != InterruptedResult || msgStatus != "complete" {
		t.Errorf("reserved message = %q/%q", content, msgStatus)
	}

	// The recovered card carries a durable display payload.
	var display string
	if err := db.sqlDB.QueryRow(`SELECT display FROM tool_calls WHERE id = ?`, running.ID).
		Scan(&display); err != nil {
		t.Fatal(err)
	}
	if display == "" {
		t.Error("recovered call has no display card")
	}

	// Idempotent: a second pass has nothing left to close.
	rep2, err := db.SweepInterruptedToolCalls(ctx)
	if err != nil {
		t.Fatalf("second sweep: %v", err)
	}
	if rep2.ToolCalls != 0 || rep2.StreamingMessages != 0 {
		t.Errorf("second sweep was not idempotent: %+v", rep2)
	}
}

// GenerationRows returns exactly the assistant rounds and audit cards a
// reconnected stream needs, in row order, and reports whether the newest row
// has reached a terminal status. Tool result rows never cross the wire.
func TestGenerationRowsReplaySnapshot(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	u := mkUser("snapshot@test.io")
	if err := db.CreateUser(ctx, u); err != nil {
		t.Fatal(err)
	}
	c := mkConv(t, db, u.ID, "snap")

	r1 := &Message{ConversationID: c.ID, Role: "assistant", Status: "complete", GenerationID: "gen-x"}
	r2 := &Message{ConversationID: c.ID, Role: "assistant", Status: "streaming", GenerationID: "gen-x"}
	other := &Message{ConversationID: c.ID, Role: "assistant", Status: "complete", GenerationID: "gen-y"}
	for _, m := range []*Message{r1, r2, other} {
		if err := db.AddMessage(ctx, u.ID, m); err != nil {
			t.Fatal(err)
		}
	}
	tc1 := &ToolCall{MessageID: r1.ID, LLMCallID: "c1", Tool: "fs_read", Arguments: `{}`, Status: "ok"}
	tc2 := &ToolCall{MessageID: r2.ID, LLMCallID: "c2", Tool: "code_run", Arguments: `{}`, Status: "pending_approval"}
	if err := db.AddToolCall(ctx, tc1); err != nil {
		t.Fatal(err)
	}
	if err := db.AddToolCall(ctx, tc2); err != nil {
		t.Fatal(err)
	}
	// A role='tool' row exists but must stay out of the replay snapshot.
	if err := db.AddMessage(ctx, u.ID, &Message{ConversationID: c.ID, Role: "tool",
		ToolCallID: "c1", Content: `{}`, GenerationID: "gen-x"}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.GenerationRows(ctx, c.ID, "gen-x")
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Rounds) != 2 {
		t.Fatalf("rounds = %d, want 2 (only gen-x assistant rows)", len(snap.Rounds))
	}
	if snap.Rounds[0].ID != r1.ID || snap.Rounds[1].ID != r2.ID {
		t.Errorf("round order = %s, %s", snap.Rounds[0].ID, snap.Rounds[1].ID)
	}
	if snap.Finished {
		t.Error("snapshot with a streaming newest row must report Finished=false")
	}
	if len(snap.Rounds[0].Calls) != 1 || snap.Rounds[0].Calls[0].LLMCallID != "c1" {
		t.Errorf("round 1 calls = %+v", snap.Rounds[0].Calls)
	}
	if len(snap.Rounds[1].Calls) != 1 || snap.Rounds[1].Calls[0].Status != "pending_approval" {
		t.Errorf("round 2 calls = %+v", snap.Rounds[1].Calls)
	}

	// An unknown generation is an empty snapshot, not an error. The HTTP
	// liveness gate (not this row query) decides whether a replay may attach.
	empty, err := db.GenerationRows(ctx, c.ID, "nope")
	if err != nil {
		t.Fatal(err)
	}
	if len(empty.Rounds) != 0 {
		t.Errorf("unknown generation snapshot = %+v, want no rounds", empty)
	}
}
