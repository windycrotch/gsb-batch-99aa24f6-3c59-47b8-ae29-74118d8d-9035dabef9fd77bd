package ui

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"freud/internal/db"
)

func TestResolveDashboardRange(t *testing.T) {
	loc := time.FixedZone("UTC-3", -3*3600)
	now := time.Date(2026, 12, 2, 17, 25, 0, 0, loc)

	// Default -> 24h (hourly).
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	spec := resolveDashboardRange(req, now)
	if spec.Range != chartPreset24h || !spec.Hourly || spec.FilterErr != "" {
		t.Fatalf("unexpected default range: %+v", spec)
	}
	if spec.End.Sub(spec.Start) != 24*time.Hour {
		t.Fatalf("expected 24h span, got %v", spec.End.Sub(spec.Start))
	}

	// Preset 7d -> 7 local days.
	req = httptest.NewRequest(http.MethodGet, "/?range=7d", nil)
	spec = resolveDashboardRange(req, now)
	if spec.Range != chartPreset7d || spec.Hourly || spec.FromInput != "2026-11-26" || spec.ToInput != "2026-12-02" {
		t.Fatalf("unexpected 7d range: %+v", spec)
	}
	if got := len(makeTimeBuckets(spec)); got != 7 {
		t.Fatalf("expected 7 daily buckets, got %d", got)
	}

	// Preset 30d -> 30 local days.
	req = httptest.NewRequest(http.MethodGet, "/?range=30d", nil)
	spec = resolveDashboardRange(req, now)
	if spec.Range != chartPreset30d || spec.Hourly || spec.ToInput != "2026-12-02" {
		t.Fatalf("unexpected 30d range: %+v", spec)
	}
	if got := len(makeTimeBuckets(spec)); got != 30 {
		t.Fatalf("expected 30 daily buckets, got %d", got)
	}

	// Custom single day without explicit range -> 24 hourly buckets for that date.
	req = httptest.NewRequest(http.MethodGet, "/?from=2026-11-28&to=2026-11-28", nil)
	spec = resolveDashboardRange(req, now)
	if spec.Range != chartPresetCustom || !spec.Hourly || spec.FromInput != "2026-11-28" || spec.ToInput != "2026-11-28" {
		t.Fatalf("unexpected single-day custom range: %+v", spec)
	}
	if got := len(makeTimeBuckets(spec)); got != 24 {
		t.Fatalf("expected 24 hourly buckets for single day, got %d", got)
	}

	// Reversed custom dates are normalized cleanly.
	req = httptest.NewRequest(http.MethodGet, "/?range=custom&from=2026-12-01&to=2026-11-25", nil)
	spec = resolveDashboardRange(req, now)
	if spec.FromInput != "2026-11-25" || spec.ToInput != "2026-12-01" || spec.Hourly {
		t.Fatalf("expected swapped custom range, got %+v", spec)
	}
	if got := len(makeTimeBuckets(spec)); got != 7 {
		t.Fatalf("expected 7 daily buckets for Nov 25..Dec 01, got %d", got)
	}

	// Invalid custom date falls back to 24h and reports FilterErr.
	req = httptest.NewRequest(http.MethodGet, "/?range=custom&from=bad-date", nil)
	spec = resolveDashboardRange(req, now)
	if spec.Range != chartPreset24h || spec.FilterErr == "" {
		t.Fatalf("expected fallback to 24h with FilterErr, got %+v", spec)
	}
}

func TestBuildExecutionChartAndDashboardHandlers(t *testing.T) {
	tmp := t.TempDir()
	flowsDir := filepath.Join(tmp, "flows")
	includesDir := filepath.Join(tmp, "includes")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(includesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	store, err := db.Open(filepath.Join(tmp, "dash.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	ctx := context.Background()
	now := time.Now().UTC()
	// Add 2 succeeded and 1 failed within the last hour (inside 24h), plus 1 older failed run 10 days ago (only in 30d / custom).
	for i, status := range []string{db.StatusSuccess, db.StatusSuccess, db.StatusFailed} {
		id := "run-" + string(rune('a'+i))
		if err := store.CreateRun(ctx, id, "etl"); err != nil {
			t.Fatal(err)
		}
		if err := store.FinishRun(ctx, id, status); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.CreateRun(ctx, "run-old-10d", "etl"); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(ctx, "run-old-10d", db.StatusFailed); err != nil {
		t.Fatal(err)
	}
	oldTS := now.AddDate(0, 0, -10).Format(time.RFC3339Nano)
	rawDB, err := sql.Open("sqlite", filepath.Join(tmp, "dash.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`UPDATE runs SET created_at = ? WHERE id = ?`, oldTS, "run-old-10d"); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	// Verify pure chart builder aggregates accurately across time buckets.
	points, err := store.ListRunStatusPointsInRange(ctx, now.Add(-24*time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	spec := resolveDashboardRange(httptest.NewRequest(http.MethodGet, "/?range=24h", nil), time.Now())
	chart := buildExecutionChart(spec, points)
	if !chart.HasData || chart.Total != 3 || chart.Success != 2 || chart.Failed != 1 || chart.SuccessRate != "67%" {
		t.Fatalf("unexpected built chart summary: %+v", chart)
	}

	// Verify HTTP Dashboard & partial endpoints render chart, presets, and preserve range in hx-get.
	srv, err := NewServer(store, Config{
		FlowsDir:    flowsDir,
		IncludesDir: includesDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, "Executions Over Time") ||
		!strings.Contains(body, `<div class="stat-value">3</div>`) ||
		!strings.Contains(body, `hx-get="/partials/dashboard?range=24h&amp;from=`) ||
		!strings.Contains(body, "Success:") || !strings.Contains(body, "Failed:") {
		t.Fatalf("unexpected default dashboard HTML (code=%d)", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/?range=7d", nil))
	body7d := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body7d, "Last 7 days") ||
		!strings.Contains(body7d, `<div class="stat-value">3</div>`) ||
		!strings.Contains(body7d, `hx-get="/partials/dashboard?range=7d&amp;from=`) {
		t.Fatalf("unexpected 7d dashboard HTML (code=%d)", rec.Code)
	}

	// Switching to 30d includes the 10-day-old failed run in Total Executions (4) and Failed (2).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/?range=30d", nil))
	body30d := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body30d, `<div class="stat-value">4</div>`) ||
		!strings.Contains(body30d, `<div class="stat-value failed">2</div>`) ||
		!strings.Contains(body30d, `Rate: 50%`) {
		t.Fatalf("unexpected 30d filtered stats HTML (code=%d)", rec.Code)
	}

	today := time.Now().Format("2006-01-02")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/partials/dashboard?range=custom&from="+today+"&to="+today, nil))
	partial := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(partial, "Rate: 67%") || !strings.Contains(partial, "3 runs") {
		t.Fatalf("unexpected custom partial HTML (code=%d): %s", rec.Code, partial)
	}
}
