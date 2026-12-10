package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dimasma0305/wp-taint-scan/internal/scanjob"
)

// httpBlockingScanner implements scanjob.Scanner for handler tests without
// network or subprocesses.
type httpBlockingScanner struct {
	gate chan struct{}
	once sync.Once
}

func (s *httpBlockingScanner) Run(ctx context.Context, slug, version string, setStatus func(scanjob.Status)) (*scanjob.Result, error) {
	setStatus(scanjob.StatusScanning)
	select {
	case <-s.gate:
	case <-ctx.Done():
		return nil, context.Canceled
	}
	return &scanjob.Result{}, nil
}

func newTestServer(t *testing.T) (*httptest.Server, *scanjob.Manager, *httpBlockingScanner) {
	t.Helper()
	sc := &httpBlockingScanner{gate: make(chan struct{})}
	mgr := scanjob.New(scanjob.Config{Concurrency: 1, Runner: sc})
	t.Cleanup(mgr.Close)
	srv := &apiServer{mgr: mgr}
	mux := http.NewServeMux()
	srv.routes(mux)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts, mgr, sc
}

func postJSON(t *testing.T, url string, body string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func getJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// TestHTTPCancelBatchEndToEnd drives the real HTTP routes: submit a batch with
// explicit versions (no wp.org lookup), cancel it as a unit, and verify every
// job is terminal and the batch endpoint reports only final states.
func TestHTTPCancelBatchEndToEnd(t *testing.T) {
	ts, mgr, sc := newTestServer(t)

	status, body := postJSON(t, ts.URL+"/api/scan",
		`{"slug":"demo","name":"Demo","versions":["1.0","2.0","3.0"]}`)
	if status != http.StatusAccepted {
		t.Fatalf("scan status = %d body=%v", status, body)
	}
	batchID, _ := body["batch_id"].(string)
	if batchID == "" {
		t.Fatal("missing batch_id in scan response")
	}

	// Wait for the first job (single worker) to start; the rest stay queued.
	waitHTTP(t, func() bool {
		for _, j := range mgr.List(batchID) {
			if j.Status == scanjob.StatusScanning {
				return true
			}
		}
		return false
	}, "first job scanning")

	status, body = postJSON(t, ts.URL+"/api/cancel-batch?batch="+batchID, "")
	if status != http.StatusOK {
		t.Fatalf("cancel-batch status = %d body=%v", status, body)
	}
	if canceled, _ := body["canceled"].(float64); canceled != 3 {
		t.Errorf("canceled = %v, want 3", body["canceled"])
	}
	close(sc.gate)

	waitHTTP(t, func() bool {
		for _, j := range mgr.List(batchID) {
			if !j.Status.Terminal() {
				return false
			}
		}
		return true
	}, "all jobs terminal")

	// GET /api/batch must exist and report terminal status counts only.
	status, body = getJSON(t, ts.URL+"/api/batch?id="+batchID)
	if status != http.StatusOK {
		t.Fatalf("batch status = %d body=%v", status, body)
	}
	statusMap, _ := body["status"].(map[string]any)
	for s, n := range statusMap {
		st := scanjob.Status(s)
		if !st.Terminal() {
			t.Errorf("batch still reports intermediate status %s=%v", s, n)
		}
	}

	// Canceling an unknown batch is a clean 404, not a crash.
	if code, _ := postJSON(t, ts.URL+"/api/cancel-batch?batch=nope", ""); code != http.StatusNotFound {
		t.Errorf("unknown batch cancel code = %d, want 404", code)
	}
}

// TestHTTPDuplicateSubmissionSharesJob: two concurrent scan requests for the
// same version converge on one job through the HTTP layer.
func TestHTTPDuplicateSubmissionSharing(t *testing.T) {
	ts, _, _ := newTestServer(t)

	var wg sync.WaitGroup
	ids := make(chan string, 8)
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, b := postJSON(t, ts.URL+"/api/scan", `{"slug":"dup","versions":["9.9"]}`)
			jobs, _ := b["jobs"].([]any)
			if len(jobs) == 1 {
				if j, ok := jobs[0].(map[string]any); ok {
					ids <- j["id"].(string)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(ids)

	uniq := map[string]struct{}{}
	for id := range ids {
		uniq[id] = struct{}{}
	}
	if len(uniq) != 1 {
		t.Fatalf("concurrent HTTP duplicates produced %d jobs, want 1", len(uniq))
	}
}

func waitHTTP(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", msg)
}
