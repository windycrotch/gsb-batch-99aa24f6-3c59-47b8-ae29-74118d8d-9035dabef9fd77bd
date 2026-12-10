package server

import (
	"net/http"
	"sync"
	"time"

	"mullsmith/internal/chat"
)

// GET /api/v1/generations/{id}/events — reconnect to a live generation's SSE
// stream. This is the replay half of the single-state-flow contract: when a
// browser tab refreshes or its POST stream drops while a generation is still
// running, the durable rows plus the live event fan-out reconstruct the exact
// view the original stream had reached, so no card is shown twice and no
// approval prompt gets stuck on a spinner.
//
// Sequence:
//  1. liveness + ownership gate (the registry); a finished/foreign/unknown
//     generation answers 404 and the client reloads ordinary history;
//  2. attach a replay subscriber BEFORE reading the snapshot and capture its
//     sequence fence, so no event produced during the read can be missed,
//     while events the snapshot already covers are never re-emitted;
//  3. emit the synthesized history (round/tool/approval events from rows);
//  4. forward every subsequent live event until the generation's done;
//  5. if the snapshot was already terminal, emit its synthesized done and
//     close — the registry can disappear at any moment without stranding us.
func (s *Server) handleGenerationEvents(w http.ResponseWriter, r *http.Request) {
	user := UserFrom(r.Context())
	genID := r.PathValue("id")

	// Gate first: a finished/foreign/unknown generation is indistinguishable
	// 404, and no replay resources are attached for it.
	if _, ok := s.chat.LiveGeneration(genID, user.ID); !ok {
		writeAPIError(w, r, http.StatusNotFound, "not_found", "no live generation")
		return
	}

	// Attach before the snapshot read. The fence records every event already
	// assigned a sequence number; the snapshot below reflects at least that
	// state, so those frames must not be sent twice.
	subID, live, _, attached := s.chat.AttachReplay(genID, user.ID)
	if !attached {
		// It ended between the gate and the attach: the rows are now the
		// whole truth, answer 404 so the client reloads them.
		writeAPIError(w, r, http.StatusNotFound, "not_found", "no live generation")
		return
	}
	defer s.chat.DropReplay(genID, subID)

	snap, ok, err := s.chat.ReplaySnapshotRows(r.Context(), genID, user.ID)
	if err != nil {
		s.logger.Error("replay snapshot failed", "error", err, "generation", genID)
		writeAPIError(w, r, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	if !ok {
		writeAPIError(w, r, http.StatusNotFound, "not_found", "no live generation")
		return
	}
	// The snapshot reflects every event up to at least the attach fence.
	// Drain the replay channel of anything buffered before this point: those
	// frames are covered by the synthesized snapshot below, and emitting them
	// again would render a card twice. Events arriving after this drain carry
	// sequence numbers above the fence and reach the tail loop normally.
	drainBuffered(live)

	conn, err := newSSE(w)
	if err != nil {
		return
	}
	defer conn.Close()

	// Synthesized past. The approval-id lookup reuses the same registry the
	// approval POST resolves against, so a re-announced prompt is the SAME
	// pending decision, not a new unanswerable one. The rememberable flag
	// follows the same eligibility rules as the original live prompt.
	events := chat.SnapshotEvents(snap,
		func(callID string) string {
			return s.chat.ApprovalIDForCall(genID, user.ID, callID)
		},
		s.chat.RememberableFor,
	)
	for _, ev := range events {
		if err := conn.Event(ev.Kind(), ev); err != nil {
			return // client gone; the live generation continues unaffected
		}
	}
	if snap.Finished {
		// The rows are already terminal: synthesize the done and close, and
		// drain anything the tail might still deliver (the generation can end
		// between the snapshot read and this write).
		drainBuffered(live)
		done := chat.SnapshotDone(snap)
		_ = conn.Event(done.Kind(), done)
		return
	}

	// Forward the live tail. The registry closes the channel when the
	// generation ends, the request context unblocks when the browser leaves,
	// and the heartbeat keeps proxies alive (and reveals a dead client) during
	// a long approval wait where no events flow.
	heartbeat := newReplayHeartbeat(conn)
	defer heartbeat.stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.tick():
			if err := conn.Comment("ping"); err != nil {
				return
			}
		case ev, open := <-live:
			if !open {
				return
			}
			if err := conn.Event(ev.Kind(), ev); err != nil {
				return
			}
			heartbeat.poke()
			if _, isDone := ev.(chat.Finished); isDone {
				return
			}
		}
	}
}

// replayHeartbeat drives SSE pings on a fixed cadence without a goroutine per
// frame. It is a timer channel the handler selects on; poke() resets it after
// every real event so quiet periods — not active streaming — own the rhythm.
type replayHeartbeat struct {
	t     *time.Timer
	mu    sync.Mutex
	fired bool
}

const replayPingInterval = 15 * time.Second

func newReplayHeartbeat(_ *sseConn) *replayHeartbeat {
	return &replayHeartbeat{t: time.NewTimer(replayPingInterval)}
}

// tick exposes the timer channel; a stopped timer yields a nil channel that
// blocks forever in a select, which is the desired post-stop behaviour.
func (h *replayHeartbeat) tick() <-chan time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.fired {
		return nil
	}
	return h.t.C
}

// poke restarts the interval after a frame was successfully written.
func (h *replayHeartbeat) poke() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.fired {
		return
	}
	if !h.t.Stop() {
		select {
		case <-h.t.C:
		default:
		}
	}
	h.t.Reset(replayPingInterval)
}

func (h *replayHeartbeat) stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.fired {
		h.fired = true
		h.t.Stop()
	}
}

// drainBuffered empties frames already queued on a replay channel before the
// durable snapshot was read. The snapshot covers them, so they must not be
// forwarded as part of the live tail. A closed channel drains to completion
// and then reports !ok, which the tail loop treats as a normal end.
func drainBuffered(ch <-chan chat.Event) {
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		default:
			return
		}
	}
}
