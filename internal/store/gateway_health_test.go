package store

import (
	"path/filepath"
	"testing"
	"time"
)

func TestGatewayHealthMatchesJournalAndTokenSeries(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "health.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := t.Context()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for _, entry := range []LogEntry{
		{TS: now.Add(-25 * time.Hour), Status: 502, ErrorType: "bad_stream"},
		{TS: now.Add(-2 * time.Hour), Status: 504, ErrorType: "timeout"},
		{TS: now, Status: 502, ErrorType: "bad_stream", Trace: &RequestTrace{QueueMS: 30}},
		{TS: now, Status: 409, ErrorType: "recovery_pending"},
		{TS: now, Status: 200, Trace: &RequestTrace{Dialog: "recovered"}, PromptTokens: 10, CachedTokens: 12, CompTokens: 2},
		{TS: now, Status: 200, PromptTokens: 15, CachedTokens: 4, CompTokens: 3},
	} {
		entry.KeyID, entry.TokenID = 1, 2
		if err := st.LogRequest(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}
	health, err := st.RecentGatewayHealth(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if health.Day.Requests != 5 || health.Hour.Requests != 4 || health.Day.Errors["timeout"] != 1 ||
		health.Hour.Errors["stream"] != 1 || health.Hour.QueueMS != 30 || health.Hour.QueueSamples != 2 ||
		health.Hour.RecoveryAttempts != 2 || health.Hour.Recovered != 1 {
		t.Fatalf("unexpected health: %+v", health)
	}
	rows, count, err := st.QueryLog(ctx, LogFilter{Since: health.Hour.From, Until: health.Hour.Until.Add(-time.Second), ErrorCause: "stream"})
	if err != nil || len(rows) != 1 || count != health.Hour.Errors["stream"] || rows[0].ErrorType != "bad_stream" {
		t.Fatalf("filtered journal: %+v, %d, %v", rows, count, err)
	}
	for _, filter := range []struct {
		group string
		count int
	}{
		{group: "queue", count: health.Hour.QueueSamples},
		{group: "recovery", count: health.Hour.RecoveryAttempts},
	} {
		rows, count, err := st.QueryLog(ctx, LogFilter{
			Since: health.Hour.From, Until: health.Hour.Until.Add(-time.Second), TraceGroup: filter.group,
		})
		if err != nil || count != filter.count || len(rows) != count {
			t.Fatalf("journal filtered by %s: %+v, count %d, error %v", filter.group, rows, count, err)
		}
	}
	series, err := st.SeriesByHour(ctx, 1, 2, health.Hour.From, health.Hour.Until)
	if err != nil || len(series) != 1 {
		t.Fatalf("series: %+v, %v", series, err)
	}
	if p := series[0]; p.Input != 25 || p.Cached != 14 || p.Output != 5 || p.Tokens != 30 {
		t.Fatalf("token breakdown: %+v", p)
	}
}
