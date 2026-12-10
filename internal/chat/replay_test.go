package chat

import (
	"context"
	"testing"
	"time"

	"mullsmith/internal/store"
)

// A reconnected stream attaches to a live generation, receives every event
// produced after the attach (and none from another generation), and its
// channel closes when the generation finishes.
func TestRegistryReplayFanOutAndClose(t *testing.T) {
	r := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, err := r.Start("conv-replay", "user-1", 0, 0, cancel)
	if err != nil {
		t.Fatal(err)
	}
	_ = ctx
	id, ch, fence, ok := r.AttachReplay(g.ID, "user-1")
	if !ok {
		t.Fatal("AttachReplay refused the owner")
	}
	if fence != 0 {
		t.Errorf("fresh attach fence = %d, want 0", fence)
	}
	// A foreign account cannot subscribe.
	if _, _, _, foreignOK := r.AttachReplay(g.ID, "intruder"); foreignOK {
		t.Fatal("foreign replay attach succeeded")
	}

	r.BroadcastReplay(g.ID, ToolStarted{CallID: "c1"})
	r.BroadcastReplay(g.ID, ToolFinished{CallID: "c1", Status: "ok"})
	for i := 0; i < 2; i++ {
		select {
		case ev := <-ch:
			if ev.Kind() != []string{"tool_start", "tool_end"}[i] {
				t.Errorf("event %d = %s", i, ev.Kind())
			}
		case <-time.After(time.Second):
			t.Fatal("replay subscriber missed an event")
		}
	}

	// A subscriber attaching AFTER events exist gets a non-zero fence and
	// must not receive the already-broadcast frames — the durable snapshot
	// covers them, so re-emitting would duplicate cards.
	id2, ch2, fence2, ok2 := r.AttachReplay(g.ID, "user-1")
	if !ok2 || fence2 != 2 {
		t.Fatalf("late attach = ok %v fence %d, want fence 2", ok2, fence2)
	}
	r.BroadcastReplay(g.ID, TextDelta{Text: "tail"})
	select {
	case ev := <-ch2:
		if ev.Kind() != "token" {
			t.Errorf("late subscriber received %s, want only the post-fence token", ev.Kind())
		}
	case <-time.After(time.Second):
		t.Fatal("late subscriber missed its tail event")
	}
	r.DropReplay(g.ID, id2)

	// Finish closes the subscriber channel exactly once; a late broadcast is
	// a no-op rather than a send-on-closed-channel panic.
	r.Finish(g)
	r.BroadcastReplay(g.ID, Finished{})
	select {
	case _, open := <-ch:
		if open {
			t.Fatal("replay channel stayed open after Finish")
		}
	case <-time.After(time.Second):
		t.Fatal("replay channel was not closed")
	}
	r.DropReplay(g.ID, id) // idempotent on an already-finished generation
}

// A full replay subscriber is dropped instead of stalling the generation, so
// a dead browser cannot apply backpressure to the live stream.
func TestRegistryReplayDropsSlowSubscriber(t *testing.T) {
	r := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, err := r.Start("conv-slow", "user-1", 0, 0, cancel)
	if err != nil {
		t.Fatal(err)
	}
	_ = ctx
	_, ch, _, ok := r.AttachReplay(g.ID, "user-1")
	if !ok {
		t.Fatal("attach failed")
	}
	// Fill the buffer, then one more: the subscriber must be dropped without
	// blocking.
	for i := 0; i < replayBuffer+1; i++ {
		r.BroadcastReplay(g.ID, TextDelta{Text: "x"})
	}
	// After the drop, further broadcasts never panic and the channel simply
	// retains its buffered contents.
	r.BroadcastReplay(g.ID, TextDelta{Text: "y"})
	if cap(ch) != replayBuffer {
		t.Errorf("replay buffer = %d", cap(ch))
	}
	r.Finish(g)
}

// The approval registry binds a tool call id to its approval id, so a
// re-announced prompt resolves the SAME parked decision channel; a second
// resolution is rejected once answered.
func TestRegistryApprovalRebindsCallID(t *testing.T) {
	r := NewRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, err := r.Start("conv-approval", "user-1", 0, 0, cancel)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Finish(g)
	_ = ctx

	apID, dec, ok := r.AddApproval(g.ID, "call-42")
	if !ok {
		t.Fatal("AddApproval failed")
	}
	if got := r.ApprovalForCall(g.ID, "user-1", "call-42"); got != apID {
		t.Errorf("ApprovalForCall = %q, want %q", got, apID)
	}
	if r.ApprovalForCall(g.ID, "intruder", "call-42") != "" {
		t.Error("foreign approval lookup succeeded")
	}
	if !r.ResolveApproval(g.ID, apID, "user-1", true, true) {
		t.Fatal("ResolveApproval rejected a live approval")
	}
	select {
	case d := <-dec:
		if !d.Approve || !d.Remember {
			t.Errorf("decision = %+v", d)
		}
	case <-time.After(time.Second):
		t.Fatal("decision channel not delivered")
	}
	// Once answered, the call binding and the approval id are both gone.
	if r.ApprovalForCall(g.ID, "user-1", "call-42") != "" {
		t.Error("approval binding survived resolution")
	}
	if r.ResolveApproval(g.ID, apID, "user-1", false, false) {
		t.Error("a resolved approval accepted a second decision")
	}
}

// SnapshotEvents renders the durable rows into the same event sequence the
// live stream emitted, including a re-announced approval prompt carrying the
// live approval id; a pending row whose prompt already died degrades to a
// terminal card instead of unanswerable controls.
func TestSnapshotEventsReconstructsView(t *testing.T) {
	snap := &store.GenerationSnapshot{
		GenerationID: "gen-1",
		Rounds: []store.Message{
			{
				ID: "m1", ConversationID: "conv-1", Role: "assistant", Status: "complete",
				Calls: []store.ToolCall{
					{LLMCallID: "c1", Tool: "fs_read", Arguments: `{}`, Status: "ok",
						Display: `{"summary":"read file","data":null}`},
				},
			},
			{
				ID: "m2", ConversationID: "conv-1", Role: "assistant", Status: "streaming",
				Calls: []store.ToolCall{
					{LLMCallID: "c2", Tool: "code_run", Arguments: `{"script":"ls"}`,
						Status: "pending_approval"},
				},
			},
		},
	}
	events := SnapshotEvents(snap,
		func(callID string) string {
			if callID == "c2" {
				return "ap-9"
			}
			return ""
		},
		// code_run is rememberable with no MCP server id; everything else isn't.
		func(tool string) (bool, string) {
			if tool == "code_run" {
				return true, ""
			}
			return false, ""
		},
	)
	kinds := make([]string, len(events))
	for i, e := range events {
		kinds[i] = e.Kind()
	}
	want := []string{"start", "tool_start", "tool_end", "round", "tool_start", "awaiting_approval"}
	if len(kinds) != len(want) {
		t.Fatalf("kinds = %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("event %d = %s, want %s (all: %v)", i, kinds[i], want[i], kinds)
		}
	}
	ap, ok := events[5].(ApprovalRequested)
	if !ok || ap.ApprovalID != "ap-9" || ap.CallID != "c2" {
		t.Fatalf("re-announced approval = %+v", events[5])
	}
	if !ap.Rememberable || ap.RememberServer != "" {
		t.Errorf("code_run rememberable = %+v", ap)
	}
	// The finished round's card keeps its stored summary.
	end, ok := events[2].(ToolFinished)
	if !ok || end.Status != "ok" || end.Summary != "read file" {
		t.Fatalf("replayed tool_end = %+v", events[2])
	}

	// A pending call whose live prompt is gone: no controls, terminal card.
	degraded := SnapshotEvents(snap, func(string) string { return "" }, func(string) (bool, string) {
		return true, ""
	})
	var hasApproval bool
	for _, e := range degraded {
		if e.Kind() == "awaiting_approval" {
			hasApproval = true
		}
	}
	if hasApproval {
		t.Error("dead approval prompt was re-announced as live")
	}

	// A non-rememberable tool (fs_delete) never carries the checkbox offer.
	nonRememberable := *snap
	nonRememberable.Rounds = []store.Message{{
		ID: "m3", ConversationID: "conv-1", Role: "assistant", Status: "streaming",
		Calls: []store.ToolCall{{LLMCallID: "c3", Tool: "fs_delete", Arguments: `{}`,
			Status: "pending_approval"}},
	}}
	withPrompt := SnapshotEvents(&nonRememberable,
		func(string) string { return "ap-3" },
		func(tool string) (bool, string) { return tool == "code_run", "" },
	)
	for _, e := range withPrompt {
		if ap, ok := e.(ApprovalRequested); ok && ap.Rememberable {
			t.Errorf("fs_delete prompt was marked rememberable: %+v", ap)
		}
	}

	done := SnapshotDone(snap)
	if done.GenerationID != "gen-1" || len(done.Rounds) != 2 {
		t.Fatalf("snapshot done = %+v", done)
	}
}
