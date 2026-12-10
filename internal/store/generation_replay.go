package store

import (
	"context"
	"time"
)

// GenerationSnapshot is the durable projection a reconnected SSE client
// rebuilds its view from. It contains ONLY what the live stream's events
// could have revealed: the generation's assistant round rows (including a
// still-streaming current row) and their tool-call audit rows. Role='tool'
// result messages never cross the wire as their own events — their content
// lives on the tool cards — so they are intentionally absent.
type GenerationSnapshot struct {
	// GenerationID echoes the rows' generation marker.
	GenerationID string
	// Rounds are the generation's assistant rows in row order
	// (created_at, id), each carrying its tool_calls in proposal order.
	Rounds []Message
	// Finished is true once the newest round row has left 'streaming'. A
	// generation whose rows are all terminal can only be replayed up to its
	// terminal done event; afterwards the ordinary history endpoint is the
	// source of truth.
	Finished bool
}

// GenerationRows loads the replay snapshot for one live generation. The
// conversation ownership check is the caller's (HTTP layer); this returns
// ErrNoRows-free empty results for an unknown generation so the handler can
// answer the same indistinguishable 404 it gives for any other missing
// subject. Calls are attached with the same projection the history endpoint
// uses, so a replayed card and a reloaded card are byte-identical.
func (d *DB) GenerationRows(ctx context.Context, convID, generationID string) (*GenerationSnapshot, error) {
	rows, err := d.sqlDB.QueryContext(ctx,
		`SELECT id, conversation_id, role, content, status, created_at, generation_id, status_note
		 FROM messages
		 WHERE conversation_id = ? AND generation_id = ? AND role = 'assistant'
		 ORDER BY created_at ASC, id ASC`,
		convID, generationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	snap := &GenerationSnapshot{GenerationID: generationID, Finished: true}
	var ids []string
	for rows.Next() {
		var (
			m       Message
			created int64
		)
		if err := rows.Scan(&m.ID, &m.ConversationID, &m.Role, &m.Content, &m.Status,
			&created, &m.GenerationID, &m.StatusNote); err != nil {
			return nil, err
		}
		m.CreatedAt = time.Unix(created, 0)
		snap.Rounds = append(snap.Rounds, m)
		ids = append(ids, m.ID)
		// The newest row decides: while the current draft is still streaming
		// the generation has not reached its terminal state.
		snap.Finished = m.Status != "streaming"
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		calls, err := d.ToolCallsForMessages(ctx, ids)
		if err != nil {
			return nil, err
		}
		for i := range snap.Rounds {
			snap.Rounds[i].Calls = calls[snap.Rounds[i].ID]
		}
	}
	return snap, nil
}
