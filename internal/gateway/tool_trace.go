package gateway

import (
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/store"
)

type toolTraceCall struct {
	index    int
	progress time.Time
	sent     time.Time
}

type serverToolTrace struct {
	trace   *store.RequestTrace
	started time.Time
	calls   map[string]*toolTraceCall
}

func (t *serverToolTrace) findOrAdd(id, name string) *toolTraceCall {
	if call := t.calls[id]; call != nil {
		return call
	}
	if t.trace == nil || len(t.trace.ServerTools) >= 128 || id == "" || !config.ValidServerToolName(name) {
		return nil
	}
	if t.calls == nil {
		t.calls = make(map[string]*toolTraceCall)
	}
	call := &toolTraceCall{index: len(t.trace.ServerTools)}
	t.calls[id] = call
	t.trace.ServerTools = append(t.trace.ServerTools, store.ServerToolDecision{Name: name})
	return call
}

func (t *serverToolTrace) decision(id, name, status string) {
	if call := t.findOrAdd(id, name); call != nil {
		t.trace.ServerTools[call.index].Status = status
	}
}

func (t *serverToolTrace) packet(p naparnik.Packet, at time.Time, clientTools map[string]string) {
	if t.trace == nil {
		return
	}
	if delta := p.ContentDelta; !p.Finished && p.UUID == "" && p.Content == nil && delta != nil {
		if _, client := clientTools[delta.Name]; client {
			return
		}
		if call := t.findOrAdd(delta.ToolCallID, delta.Name); call != nil && call.progress.IsZero() {
			call.progress = at
			ms := at.Sub(t.started).Milliseconds()
			t.trace.ServerTools[call.index].ProgressMS = &ms
		}
		return
	}
	if !p.Finished || p.Role != RoleTool || p.Content == nil {
		return
	}
	call := t.calls[p.Content.ToolCallID]
	if call == nil {
		return
	}
	row := &t.trace.ServerTools[call.index]
	switch p.Content.Status {
	case "accepted", "rejected":
		if row.AcknowledgedMS == nil {
			ms := at.Sub(t.started).Milliseconds()
			row.AcknowledgedMS = &ms
		}
	case "ok", "error", "timeout", "ignored":
		if row.ResultStatus != "" {
			return
		}
		row.ResultStatus = p.Content.Status
		if !call.progress.IsZero() {
			ms := at.Sub(call.progress).Milliseconds()
			row.DurationMS = &ms
		}
	}
}

func (t *serverToolTrace) sent(results []naparnik.ToolResult, at time.Time) {
	for _, result := range results {
		if call := t.calls[result.ToolCallID]; result.Status == "accepted" && call != nil && call.sent.IsZero() {
			call.sent = at
		}
	}
}

// followup measures the wait for a confirmed assistant reply, not tool runtime.
func (t *serverToolTrace) followup(results []naparnik.ToolResult, at time.Time) {
	for _, result := range results {
		if call := t.calls[result.ToolCallID]; call != nil && !call.sent.IsZero() {
			row := &t.trace.ServerTools[call.index]
			if row.ReplyWaitMS == nil {
				ms := at.Sub(call.sent).Milliseconds()
				row.ReplyWaitMS = &ms
			}
		}
	}
}
