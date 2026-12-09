package store

import (
	"context"
	"testing"
	"time"
)

// TestQueryLogPeriodAndToken проверяет отбор журнала по периоду «от/до»
// и по токену: фильтры применяются вместе и не теряют границы окна.
func TestQueryLogPeriodAndToken(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	keyID, _ := st.CreateKey(ctx, "К", "…1111", []byte{1})
	first, _ := st.CreateToken(ctx, Token{KeyID: keyID, Name: "Первый", Prefix: "nr_", ServerTools: "auto", Enabled: true}, "h1", "")
	second, _ := st.CreateToken(ctx, Token{KeyID: keyID, Name: "Второй", Prefix: "nr_", ServerTools: "auto", Enabled: true}, "h2", "")

	// Времена с точностью до секунды: в базе ts хранится целым числом.
	base := time.Unix(time.Now().Unix(), 0)
	for i, tok := range []int64{first, second, first} {
		if err := st.LogRequest(ctx, LogEntry{
			TS: base.Add(time.Duration(i) * time.Hour), TokenID: tok, KeyID: keyID,
			Protocol: "openai", Model: "naparnik", Status: 200, Prompt: "вопрос",
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Окно от 30 минут до 90 минут накрывает только вторую запись.
	entries, total, err := st.QueryLog(ctx, LogFilter{
		Since: base.Add(30 * time.Minute), Until: base.Add(90 * time.Minute), Limit: 10,
	})
	if err != nil || total != 1 || len(entries) != 1 {
		t.Fatalf("окно периода: %v total=%d len=%d", err, total, len(entries))
	}
	if entries[0].TokenID != second {
		t.Fatalf("в окно попала чужая запись: token=%d", entries[0].TokenID)
	}

	// Тот же период, но с отбором по первому токену — записей быть не должно.
	_, total, err = st.QueryLog(ctx, LogFilter{
		TokenID: first, Since: base.Add(30 * time.Minute), Until: base.Add(90 * time.Minute), Limit: 10,
	})
	if err != nil || total != 0 {
		t.Fatalf("отбор по токену внутри окна: %v total=%d", err, total)
	}

	// Границы включительные: от самой записи до неё же.
	_, total, err = st.QueryLog(ctx, LogFilter{Since: base, Until: base, Limit: 10})
	if err != nil || total != 1 {
		t.Fatalf("границы окна должны включать запись: %v total=%d", err, total)
	}
}

func TestRecentLogActivityAndStatusGroups(t *testing.T) {
	st := newTestStore(t)
	ctx := t.Context()
	now := time.Unix(1800000000, 0)
	write := func(ts time.Time, status, latency int) {
		t.Helper()
		err := st.LogRequest(ctx, LogEntry{
			TS: ts, KeyID: 99, TokenID: 100, Protocol: "responses", Status: status,
			LatencyMS: latency, PromptTokens: 3, CompTokens: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	write(now.Add(-25*time.Hour), 504, 999)
	write(now.Add(-23*time.Hour), 429, 0)
	for i := 1; i <= 20; i++ {
		write(now, 200, i)
	}
	activity, err := st.RecentLogActivity(ctx, now)
	if err != nil || activity.Requests != 21 || activity.Errors != 1 || activity.Tokens != 105 ||
		activity.P95 == nil || *activity.P95 != 19 || len(activity.Buckets) != 12 ||
		activity.Buckets[0].Requests != 1 || activity.Buckets[11].Requests != 20 {
		t.Fatalf("unexpected overview: %+v, error %v", activity, err)
	}
	for i, bucket := range activity.Buckets {
		if bucket.Until.Sub(bucket.From) != 2*time.Hour ||
			(i+1 < len(activity.Buckets) && !bucket.Until.Equal(activity.Buckets[i+1].From)) {
			t.Fatalf("invalid activity interval: %+v", bucket)
		}
	}
	for group, want := range map[string]int{"success": 20, "errors": 1} {
		entries, total, err := st.QueryLog(ctx, LogFilter{
			StatusGroup: group, Protocol: "responses", Since: now.Add(-24 * time.Hour), All: true,
		})
		if err != nil || total != want || len(entries) != want {
			t.Errorf("%s: got %d rows, total %d, error %v", group, len(entries), total, err)
		}
	}
}
