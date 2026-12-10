package chat

import (
	"context"
	"encoding/json"

	"mullsmith/internal/store"
	"mullsmith/internal/tools"
)

// replaySink wraps the primary SSE sink so every event the live stream sees
// is ALSO fanned out to reconnected replay subscribers. The primary stream is
// untouched: replay is a pure side fan that can never block or fail the
// generation, and a disconnected subscriber is dropped inside the registry.
type replaySink struct {
	primary sink
	gen     *Generation
	reg     *Registry
}

func (s replaySink) Send(event Event) error {
	err := s.primary.Send(event)
	// Broadcast regardless of the primary write's outcome: a live primary
	// that just lost its browser still has durable truth to offer replays,
	// and a replay subscriber may be the only window still watching. The
	// registry no-ops once the generation finishes.
	s.reg.BroadcastReplay(s.gen.ID, event)
	return err
}

// replayEventFromCall turns one stored audit row into the event a fresh
// connection would have observed live. The same projection rules apply as
// the live tool_end (C7): status and the stored display card are the whole
// story — neither view re-parses the model-facing result.
func replayEventFromCall(msgID string, tc store.ToolCall) Event {
	card := parseStoredCard(tc.Display)
	return ToolFinished{CallID: tc.LLMCallID, MessageID: msgID, Tool: tc.Tool, Status: tc.Status, Card: card}
}

// parseStoredCard decodes the clamped card payload stored on the audit row.
// A missing or malformed payload degrades to an empty card exactly as the
// browser's own parseJSON does — never a crash.
func parseStoredCard(display string) tools.Card {
	var c tools.Card
	if display == "" {
		return c
	}
	// Unmarshal best-effort; the zero card remains a renderable shape.
	_ = json.Unmarshal([]byte(display), &c)
	return c
}

// SnapshotEvents synthesizes the SSE events that reconstruct one generation's
// current view from durable rows alone. Ordering matches the live stream:
// per round, start/round, then each call's tool_start and its current
// terminal-or-pending event. A pending_approval call is re-announced as
// awaiting_approval with the LIVE approval id (looked up from the registry),
// so the reloaded client shows working Allow/Deny controls rather than a
// stuck spinner; if the prompt is no longer live the row is rendered as an
// ordinary terminal card. rememberableFor mirrors the live path's
// approvalKey eligibility — only code_run and MCP server tools carry the
// "always allow in this conversation" offer.
func SnapshotEvents(snap *store.GenerationSnapshot, approvalIDFor func(callID string) string,
	rememberableFor func(tool string) (bool, string),
) []Event {
	if snap == nil {
		return nil
	}
	out := make([]Event, 0, len(snap.Rounds)*2)
	for i, m := range snap.Rounds {
		out = append(out, RoundStarted{
			Initial:        i == 0,
			GenerationID:   snap.GenerationID,
			MessageID:      m.ID,
			ConversationID: m.ConversationID,
			Round:          i,
		})
		for _, tc := range m.Calls {
			out = append(out, ToolStarted{
				CallID: tc.LLMCallID, MessageID: m.ID, Tool: tc.Tool,
				Arguments: tc.Arguments,
			})
			if tc.Status == "pending_approval" {
				apID := ""
				if approvalIDFor != nil {
					apID = approvalIDFor(tc.LLMCallID)
				}
				if apID == "" {
					// The parked prompt vanished (timeout raced the reconnect):
					// present the durable state as an interrupted terminal card
					// instead of controls that cannot resolve.
					out = append(out, replayEventFromCall(m.ID, tc))
					continue
				}
				rememberable := false
				serverID := ""
				if rememberableFor != nil {
					rememberable, serverID = rememberableFor(tc.Tool)
				}
				out = append(out, ApprovalRequested{
					ApprovalID: apID, CallID: tc.LLMCallID, MessageID: m.ID,
					Tool: tc.Tool, Arguments: tc.Arguments,
					Rememberable: rememberable, RememberServer: serverID,
				})
				continue
			}
			out = append(out, replayEventFromCall(m.ID, tc))
		}
	}
	return out
}

// SnapshotDone builds the terminal done event for a generation whose rows are
// already all final. The client settles every round from it exactly as the
// original live done would have; rounds carry the stored status so a reload
// mid-flight still lands on the durable verdict rather than "lost".
func SnapshotDone(snap *store.GenerationSnapshot) Finished {
	rounds := make([]RoundOutcome, 0, len(snap.Rounds))
	for _, m := range snap.Rounds {
		rounds = append(rounds, RoundOutcome{MsgID: m.ID, Status: m.Status, Note: m.StatusNote})
	}
	status := "complete"
	if len(rounds) > 0 && rounds[len(rounds)-1].Status != "complete" {
		status = rounds[len(rounds)-1].Status
	}
	return Finished{GenerationID: snap.GenerationID, Status: status, Rounds: rounds}
}

// ReplaySnapshot loads the durable snapshot a reconnected stream rebuilds
// from. The registry check is the ownership/liveness gate: a foreign or
// finished generation returns ok=false so the HTTP layer answers 404 and the
// client falls back to its ordinary history reload.
func (s *Service) ReplaySnapshot(ctx context.Context, genID, userID string) (*store.GenerationSnapshot, bool, error) {
	convID, ok := s.Generations.LiveGeneration(genID, userID)
	if !ok {
		return nil, false, nil
	}
	snap, err := s.store.GenerationRows(ctx, convID, genID)
	if err != nil {
		return nil, false, err
	}
	return snap, true, nil
}

// ReplaySnapshotRows is the snapshot read used after the replay channel is
// already attached. It re-checks liveness (the generation can end between the
// gate and the read) and then loads the rows the tail must continue from.
func (s *Service) ReplaySnapshotRows(ctx context.Context, genID, userID string) (*store.GenerationSnapshot, bool, error) {
	return s.ReplaySnapshot(ctx, genID, userID)
}

// LiveGeneration is the ownership/liveness gate for the replay HTTP handler.
func (s *Service) LiveGeneration(genID, userID string) (string, bool) {
	return s.Generations.LiveGeneration(genID, userID)
}

// ApprovalIDForCall exposes the live approval id for a reconnecting client,
// scoped to a generation the caller owns.
func (s *Service) ApprovalIDForCall(genID, userID, callID string) string {
	return s.Generations.ApprovalForCall(genID, userID, callID)
}

// RememberableFor mirrors approvalKey's eligibility rules from the tool name
// alone: code_run and tools that carry a non-empty MCP server id can offer
// "always allow in this conversation"; every other tool (fs_delete, …) is a
// per-call prompt. The replay snapshot stores only the tool name, so the MCP
// branch is derived from the configured/registered tool when available and
// otherwise falls back to the conservative non-rememberable answer.
func (s *Service) RememberableFor(toolName string) (bool, string) {
	if toolName == "code_run" {
		return true, ""
	}
	if tool, ok := s.Tools.GetFor("unused", toolName); ok {
		if mcp, ok := tool.(interface{ MCPServerID() string }); ok && mcp.MCPServerID() != "" {
			return true, mcp.MCPServerID()
		}
	}
	return false, ""
}

// AttachReplay / DropReplay are thin service wrappers over the registry so
// the HTTP layer never touches the registry directly. The fence is the event
// sequence at attach time: the snapshot read that follows covers everything
// up to and including it, so the handler only forwards tail events above it.
func (s *Service) AttachReplay(genID, userID string) (uint64, <-chan Event, uint64, bool) {
	return s.Generations.AttachReplay(genID, userID)
}

func (s *Service) DropReplay(genID string, id uint64) {
	s.Generations.DropReplay(genID, id)
}
