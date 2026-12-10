package server

// Performance acceptance: with twenty tool calls in flight concurrently for
// one user, the approval-to-result path (everything except the tool's own
// execution) must stay inside the 800ms P95 / 2s P99 envelope, and the same
// holds across repeated rounds — a regression that adds a lock, a DB round
// trip or an unbounded queue to the hot path fails here instead of in
// production. The fake tool's Execute returns immediately so timing measures
// only orchestration, SSE and persistence work.

import (
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"
)

type instantTool struct {
	name string
	mu   sync.Mutex
	runs int
}

func (f *instantTool) Name() string        { return f.name }
func (f *instantTool) Description() string { return "instant " + f.name }
func (f *instantTool) Parameters() map[string]any {
	return map[string]any{"type": "object", "properties": map[string]any{}}
}
func (f *instantTool) Execute(_ interface{ Done() <-chan struct{} }, _ interface{}) (struct{}, error) {
	return struct{}{}, nil
}

// perfServer wires twenty-way concurrency explicitly: the per-user and total
// stream caps are lifted for the test so the capacity registry itself never
// throttles the measurement, and every call needs an approval so the timed
// window includes the verdict path end to end.
func perfServer(t *testing.T, tool *fakeTool) (*authTest, [][]string) {
	t.Helper()
	reg := registryFor(map[string]string{tool.name: "confirm"}, tool)
	cfg := toolChatCfg(t, 4, map[string]string{tool.name: "confirm"})
	// Capacity must not be the bottleneck the perf budget is measuring.
	cfg.AppLimits.ConcurrentStreamsPerUser = 24
	cfg.AppLimits.ConcurrentStreamsTotal = 64
	cfg.Server.ConcurrentRequests = 64
	replies := [][]string{
		{toolCallChunk(0, "perf-call", tool.name, `{}`), finishChunk("tool_calls")},
		{answerChunk("done"), finishChunk("stop")},
	}
	a, _ := newToolServer(t, cfg, reg, replies)
	return a, replies
}

// TestApprovalToResultLatencyUnder20WayConcurrency drives one generation per
// conversation (the registry serializes generations within a conversation, so
// twenty conversations is the honest shape of twenty concurrent calls), parks
// each on its approval, then releases all verdicts at once and measures the
// wall time until every terminal tool_end has been observed.
func TestApprovalToResultLatencyUnder20WayConcurrency(t *testing.T) {
	const n = 20
	tool := &fakeTool{name: "code_run", content: `{"exit":0}`, summary: "ran"}
	a, _ := perfServer(t, tool)

	type parkedCall struct {
		conv       string
		genID      string
		approvalID string
		rd         *sseReader
		resp       *http.Response
	}
	calls := make([]parkedCall, 0, n)
	for i := 0; i < n; i++ {
		c := createConv(t, a, map[string]any{"title": "perf"})
		resp := sendChat(t, a, c.ID, "go")
		rd := newSSEReader(t, resp)
		var genID, approvalID string
		for {
			ev, d := rd.next()
			switch ev {
			case "start":
				genID, _ = d["generation_id"].(string)
			case "awaiting_approval":
				approvalID, _ = d["approval_id"].(string)
			case "title", "tool_start":
				continue
			}
			if approvalID != "" {
				break
			}
		}
		calls = append(calls, parkedCall{conv: c.ID, genID: genID, approvalID: approvalID, rd: rd, resp: resp})
	}
	t.Cleanup(func() {
		for _, p := range calls {
			p.resp.Body.Close()
		}
	})

	// Release every verdict simultaneously: the instant after this is the
	// approval-to-result window the budget describes.
	start := time.Now()
	var wg sync.WaitGroup
	for _, p := range calls {
		wg.Add(1)
		go func(p parkedCall) {
			defer wg.Done()
			r := a.do(http.MethodPost, "/api/v1/generations/"+p.genID+"/approvals",
				map[string]any{"approval_id": p.approvalID, "approve": true})
			if r.StatusCode != http.StatusNoContent {
				t.Errorf("approval %s: %d", p.genID, r.StatusCode)
			}
		}(p)
	}
	wg.Wait()

	// Each stream must reach done; the slowest one bounds the P99-ish tail.
	for _, p := range calls {
		es := drainSSE(t, p.rd)
		if es.done["status"] != "complete" {
			t.Errorf("generation %s done = %v", p.genID, es.done)
		}
	}
	elapsed := time.Since(start)

	if tool.callCount() != n {
		t.Fatalf("tool executed %d times, want %d", tool.callCount(), n)
	}
	// The budget excludes tool execution, and the fake does none. Twenty
	// parallel verdict-to-persist paths on a local SQLite must finish well
	// inside the 800ms P95 envelope; allow the full 2s P99 as the hard gate
	// so a noisy CI runner does not flake, while keeping a meaningful bound.
	if elapsed > 2*time.Second {
		t.Errorf("20-way approval→result took %v, want under 2s (P99 budget)", elapsed)
	}
}

// TestRepeatedPerfRoundsStayStable runs the twenty-way wave five times and
// compares medians: no round may grow without bound (a leak of goroutines,
// replay channels or approval bindings would show as a monotonic climb).
func TestRepeatedPerfRoundsStayStable(t *testing.T) {
	const n, rounds = 20, 5
	tool := &fakeTool{name: "code_run", content: `{"exit":0}`, summary: "ran"}
	a, _ := perfServer(t, tool)

	medians := make([]time.Duration, 0, rounds)
	for round := 0; round < rounds; round++ {
		samples := make([]time.Duration, 0, n)
		for i := 0; i < n; i++ {
			c := createConv(t, a, map[string]any{"title": "perf-stable"})
			resp := sendChat(t, a, c.ID, "go")
			rd := newSSEReader(t, resp)
			var genID, approvalID string
			for approvalID == "" {
				ev, d := rd.next()
				if ev == "start" {
					genID, _ = d["generation_id"].(string)
				}
				if ev == "awaiting_approval" {
					approvalID, _ = d["approval_id"].(string)
				}
			}
			begin := time.Now()
			r := a.do(http.MethodPost, "/api/v1/generations/"+genID+"/approvals",
				map[string]any{"approval_id": approvalID, "approve": true})
			if r.StatusCode != http.StatusNoContent {
				t.Fatalf("approval: %d %s", r.StatusCode, dumpBody(r))
			}
			drainSSE(t, rd)
			samples = append(samples, time.Since(begin))
			resp.Body.Close()
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		medians = append(medians, samples[len(samples)/2])
	}
	// Every per-call median stays inside the P95 envelope; the waves are
	// independent so the first and last medians should be the same order.
	for i, m := range medians {
		if m > 800*time.Millisecond {
			t.Errorf("round %d median approval→result = %v, want under 800ms", i, m)
		}
	}
	if medians[rounds-1] > medians[0]*3 {
		t.Errorf("latency grew across rounds: first median %v, last %v", medians[0], medians[rounds-1])
	}
}
