package server

import (
	"net/http"
	"testing"
	"time"

	"mullsmith/internal/chat"
)

// The replay endpoint reconstructs a live generation from durable rows when a
// connection is opened mid-flight. Here the generation is parked on an
// approval prompt: the GET must re-announce the same approval id the parked
// decision channel answers, and resolving it drives the generation to its
// terminal done on BOTH streams.
func TestReplayReAnnouncesLiveApprovalAndSharesDecision(t *testing.T) {
	old := chat.ApprovalTimeout
	chat.ApprovalTimeout = 10 * time.Second
	defer func() { chat.ApprovalTimeout = old }()

	risky := &fakeTool{name: "code_run", content: `{"exit":0}`, summary: "ran"}
	ac := startApprovalFlow(t, risky)
	defer ac.resp.Body.Close()

	// Reconnect before answering: the replay stream must snapshot the same
	// generation and re-announce the approval prompt with the SAME approval id.
	replayResp := ac.a.do(http.MethodGet, "/api/v1/generations/"+ac.genID+"/events", nil)
	defer replayResp.Body.Close()
	if replayResp.StatusCode != http.StatusOK {
		t.Fatalf("replay status = %d %s", replayResp.StatusCode, dumpBody(replayResp))
	}
	rd := newSSEReader(t, replayResp)
	var reAnnounced bool
	for !reAnnounced {
		ev, d := rd.next()
		if ev == "awaiting_approval" {
			if d["approval_id"] != ac.approvalID {
				t.Fatalf("replay approval id = %v, want %q", d["approval_id"], ac.approvalID)
			}
			if d["call_id"] == nil || d["tool"] != "code_run" {
				t.Fatalf("replay prompt payload = %v", d)
			}
			reAnnounced = true
		}
		if ev == "done" || ev == "error" {
			t.Fatalf("replay ended before re-announcing the prompt: %s", ev)
		}
	}

	// Resolve through the ordinary approval endpoint once; both streams must
	// observe the single decision and the tool must run exactly once.
	if r := ac.a.do(http.MethodPost, "/api/v1/generations/"+ac.genID+"/approvals",
		map[string]any{"approval_id": ac.approvalID, "approve": true}); r.StatusCode != http.StatusNoContent {
		t.Fatalf("approve: %d %s", r.StatusCode, dumpBody(r))
	}

	// The original POST stream reaches done.
	primary := drainSSE(t, ac.rd)
	if primary.done["status"] != "complete" {
		t.Fatalf("primary done = %v", primary.done)
	}
	if risky.callCount() != 1 {
		t.Errorf("tool ran %d times, want exactly 1", risky.callCount())
	}

	// The replay stream independently reaches its own done event.
	replayDone := waitForDone(t, rd)
	if replayDone["status"] != "complete" {
		t.Errorf("replay done = %v", replayDone)
	}

	// A second replay after completion is a 404: the generation no longer
	// exists, and history is now the source of truth.
	if r := ac.a.do(http.MethodGet, "/api/v1/generations/"+ac.genID+"/events", nil); r.StatusCode != http.StatusNotFound {
		t.Errorf("post-completion replay = %d, want 404", r.StatusCode)
		r.Body.Close()
	}
}

// Replay is ownership-scoped like every other generation endpoint: another
// account gets the indistinguishable 404 and can neither observe nor resolve.
func TestReplayRejectsForeignAndUnknownGenerations(t *testing.T) {
	risky := &fakeTool{name: "code_run", content: `{}`, summary: "ran"}
	ac := startApprovalFlow(t, risky)
	defer ac.resp.Body.Close()

	b := newAuthTestOn(t, ac.a.ts, ac.a.db)
	b.invite("gk-code-3")
	if r := b.do(http.MethodPost, "/api/v1/auth/register", map[string]any{
		"email": "replay-intruder@b.io", "name": "Intruder",
		"password": "uncommon-password-9", "remember_me": false, "invite": "gk-code-3",
	}); r.StatusCode != http.StatusCreated {
		t.Fatalf("register: %d %s", r.StatusCode, dumpBody(r))
	}
	if r := b.do(http.MethodGet, "/api/v1/generations/"+ac.genID+"/events", nil); r.StatusCode != http.StatusNotFound {
		t.Errorf("foreign replay = %d, want 404", r.StatusCode)
		r.Body.Close()
	}
	if r := b.do(http.MethodGet, "/api/v1/generations/01NOPE00000000000000000/events", nil); r.StatusCode != http.StatusNotFound {
		t.Errorf("unknown replay = %d, want 404", r.StatusCode)
		r.Body.Close()
	}
	// Let the parked flow finish cleanly.
	ac.a.do(http.MethodPost, "/api/v1/generations/"+ac.genID+"/approvals",
		map[string]any{"approval_id": ac.approvalID, "approve": false})
	drainSSE(t, ac.rd)
}

// While a generation is parked on an approval prompt, a second send to the
// SAME conversation is refused before it can reserve anything: no capacity
// slot, no approval state and no tool-result placeholder may leak from the
// parked generation into the rejected one.
func TestConcurrentSendDuringApprovalIsolatesState(t *testing.T) {
	risky := &fakeTool{name: "code_run", content: `{}`, summary: "ran"}
	ac := startApprovalFlow(t, risky)
	defer ac.resp.Body.Close()

	resp := ac.a.do(http.MethodPost, "/api/v1/conversations/"+ac.conv.ID+"/messages",
		map[string]any{"content": "sneaking in while parked"})
	if resp.StatusCode != http.StatusConflict || apiErrCode(t, resp) != "generation_in_progress" {
		t.Fatalf("parked send = %d %s, want 409 generation_in_progress", resp.StatusCode, dumpBody(resp))
	}
	resp.Body.Close()

	// The parked prompt still resolves through its original approval id —
	// state the rejected send could not touch.
	if r := ac.a.do(http.MethodPost, "/api/v1/generations/"+ac.genID+"/approvals",
		map[string]any{"approval_id": ac.approvalID, "approve": true}); r.StatusCode != http.StatusNoContent {
		t.Fatalf("parked approval no longer resolves: %d %s", r.StatusCode, dumpBody(r))
	}
	es := drainSSE(t, ac.rd)
	if es.done["status"] != "complete" || risky.callCount() != 1 {
		t.Fatalf("parked generation corrupted: done=%v calls=%d", es.done, risky.callCount())
	}

	// No orphaned tool-result row from the rejected send: every tool row the
	// conversation now holds belongs to the one generation that ran.
	hist, err := ac.a.db.ContextHistory(t.Context(), ac.conv.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range hist {
		if m.Role == "tool" && m.GenerationID != ac.genID {
			t.Errorf("foreign tool placeholder leaked: %+v", m)
		}
	}
}

// waitForDone reads events until the terminal done, tolerating the heartbeat
// comments the sseReader already skips.
func waitForDone(t *testing.T, rd *sseReader) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ev, d := rd.next()
		if ev == "done" {
			return d
		}
		if ev == "error" {
			t.Fatalf("unexpected error event: %v", d)
		}
	}
	t.Fatal("replay stream never reached done")
	return nil
}
