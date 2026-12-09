package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestServerToolDailyCountsSurviveJournalPurge(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	at := time.Date(2026, 11, 29, 23, 59, 0, 0, time.Local)
	trace := &RequestTrace{ServerToolStats: make(map[string]map[string]ServerToolCounts)}
	trace.CountServerTool(at, "one", true)
	trace.CountServerTool(at.Add(2*time.Minute), "one", false)
	for i := 0; i < 2; i++ {
		if err := st.LogRequest(ctx, LogEntry{TS: at.Add(2 * time.Minute), Trace: trace}); err != nil {
			t.Fatal(err)
		}
	}
	data, err := json.Marshal(trace)
	if err != nil || strings.Contains(string(data), "one") {
		t.Fatalf("internal aggregation leaked into the request trace: %s, %v", data, err)
	}
	if _, err := st.PurgeLog(ctx, time.Time{}); err != nil {
		t.Fatal(err)
	}
	rows, err := st.ServerToolDaily(ctx, "2026-11-29", "2026-11-30")
	if err != nil || len(rows) != 2 {
		t.Fatalf("stats after purge: %+v, %v", rows, err)
	}
	if rows[0].Day != "2026-11-30" || rows[0].Rejected != 2 || rows[0].Allowed != 0 ||
		rows[1].Day != "2026-11-29" || rows[1].Allowed != 2 || rows[1].Rejected != 0 {
		t.Fatalf("stats grouped by request completion instead of call day: %+v", rows)
	}
	deleted, err := st.PurgeServerToolDaily(ctx)
	if err != nil || deleted != 2 {
		t.Fatalf("daily stats purge: %d, %v", deleted, err)
	}
	rows, err = st.ServerToolDaily(ctx, "2026-11-29", "2026-11-30")
	if err != nil || len(rows) != 0 {
		t.Fatalf("daily stats after purge: %+v, %v", rows, err)
	}
	if err := st.LogRequest(ctx, LogEntry{TS: at, Trace: trace}); err != nil {
		t.Fatal(err)
	}
	rows, err = st.ServerToolDaily(ctx, "2026-11-29", "2026-11-29")
	if err != nil || len(rows) != 1 || rows[0].Allowed != 1 {
		t.Fatalf("counters did not restart from zero: %+v, %v", rows, err)
	}
}
