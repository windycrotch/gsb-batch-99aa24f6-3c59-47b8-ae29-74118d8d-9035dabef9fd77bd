// Package cfixtest contains opt-in end-to-end verification for the
// candidate-selection determinism and tab-lifecycle fixes in
// internal/tier2_v3. The tests drive the real WorkerPool against local
// httptest fixture pages and therefore require a working Chrome/Chromium;
// they are skipped unless CFIX_BROWSER=1 is set:
//
//	CFIX_BROWSER=1 CHROME_BIN=/path/to/chrome \
//	  go test ./internal/tier2_v3/cfixtest/ -v -count=1
//
// Under the default `go test ./...` they compile and skip immediately, so the
// package adds no browser dependency to the normal test run.
package cfixtest

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/careerscout/careerscout/internal/tier2_v3"
)

// cfixJobsPayload is a rich job-list body that scores well under the existing
// classifier (shape + vocabulary) without modifying any scoring code.
func cfixJobsPayload() string {
	type job struct {
		Title      string `json:"title"`
		Location   string `json:"location"`
		Department string `json:"department"`
		ApplyURL   string `json:"apply_url"`
		ReqID      string `json:"req_id"`
		ID         string `json:"id"`
		PostedAt   string `json:"posted_at"`
	}
	jobs := make([]job, 0, 8)
	for i := 0; i < 8; i++ {
		jobs = append(jobs, job{
			Title:      fmt.Sprintf("Engineer %d", i),
			Location:   "Remote - Europe",
			Department: "Engineering",
			ApplyURL:   fmt.Sprintf("https://example.com/apply/%d", i),
			ReqID:      fmt.Sprintf("REQ-%04d", i),
			ID:         fmt.Sprintf("job-%03d", i),
			PostedAt:   "2026-01-01T00:00:00Z",
		})
	}
	b, _ := json.Marshal(map[string]interface{}{"jobs": jobs, "total": 8})
	return string(b)
}

func cfixHTML(script string) string {
	return `<!doctype html><html><head><meta charset="utf-8"><title>Careers</title></head>
<body><h1>Careers</h1><div id="root">loading</div>
<script>` + script + `</script></body></html>`
}

// cfixFixture serves the deterministic scenario pages and APIs.
func cfixFixture(t *testing.T) *httptest.Server {
	t.Helper()
	jobs := cfixJobsPayload()
	mux := http.NewServeMux()

	// High-confidence early-exit page: POST to an ATS-shaped path, rich object
	// body -> final confidence ~0.91 (>= 0.85).
	mux.HandleFunc("/early", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(cfixHTML(`fetch('/api/greenhouse.io/jobs?page=1',{method:'POST',headers:{'content-type':'application/json'},body:'{"page":1}'}).then(r=>r.text());`)))
	})
	mux.HandleFunc("/api/greenhouse.io/jobs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(jobs))
	})

	// Moderate window page: GET object scores ~0.81 (< 0.85), candidate arrives
	// early but the probe still runs the full 4s window.
	mux.HandleFunc("/good", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(cfixHTML(`fetch('/api/jobs?page=1').then(r=>r.text());`)))
	})
	mux.HandleFunc("/api/jobs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(jobs))
	})

	// Equal-confidence tie page: two byte-identical rich responses (same
	// scoring signals; only the page query differs), second fired 80ms later.
	// Their confidence (~0.81) stays below the early threshold so the window
	// selection rule (highest conf, then earliest arrival) decides the winner.
	mux.HandleFunc("/tie", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(cfixHTML(`
			fetch('/api/jobs?page=1').then(r=>r.text());
			setTimeout(()=>{ fetch('/api/jobs?page=2').then(r=>r.text()); }, 80);`)))
	})

	// Boundary race: the high-score response lands just after the 4s window
	// boundary; the bounded settle must recover it.
	mux.HandleFunc("/slowboundary", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(cfixHTML(`fetch('/api/slowjobs').then(r=>r.text());`)))
	})
	mux.HandleFunc("/api/slowjobs", func(w http.ResponseWriter, r *http.Request) {
		// The hijack's duplicate fetch reaches the server roughly 0.2s after
		// Process starts (navigation + script + CDP pause). A 3.8s server delay
		// therefore makes the scored candidate land around t=4.0-4.1s, i.e.
		// just inside the bounded boundary settle after the 4s window.
		time.Sleep(3800 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(jobs))
	})

	// Pure noise: valid JSON but no job shape -> below MIN_CONFIDENCE, window miss.
	mux.HandleFunc("/noapi", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(cfixHTML(`fetch('/api/noise').then(r=>r.text());`)))
	})
	mux.HandleFunc("/api/noise", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"status":"ready","ts":1}`))
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func cfixChromeBin(t *testing.T) string {
	t.Helper()
	if bin := os.Getenv("CHROME_BIN"); bin != "" {
		if _, err := os.Stat(bin); err == nil {
			return bin
		}
		t.Fatalf("CHROME_BIN=%q not found", bin)
	}
	for _, p := range []string{
		`C:\Program Files\Google\Chrome\Application\chrome.exe`,
		`C:\Program Files (x86)\Google\Chrome\Application\chrome.exe`,
		`C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe`,
		"/usr/bin/google-chrome",
		"/usr/bin/chromium",
	} {
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			t.Setenv("CHROME_BIN", p)
			return p
		}
	}
	t.Skip("no Chrome/Chromium binary; set CHROME_BIN to run this suite")
	return ""
}

func cfixNewPool(t *testing.T, tabs int) *tier2_v3.WorkerPool {
	t.Helper()
	if os.Getenv("CFIX_BROWSER") != "1" {
		t.Skip("set CFIX_BROWSER=1 (and optionally CHROME_BIN) to run the browser e2e suite")
	}
	cfixChromeBin(t)
	t.Setenv("CAPTURE_PATH", "none")
	t.Setenv("BROWSER_TABS", fmt.Sprint(tabs))
	t.Setenv("MIN_CONFIDENCE", "0.60")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	wp := tier2_v3.NewWorkerPool(ctx, 0, zap.NewNop(), nil, "cfix-browser")
	t.Cleanup(wp.Close)
	return wp
}

func cfixPercentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func cfixProbe(t *testing.T, wp *tier2_v3.WorkerPool, url string, timeout time.Duration) (tier2_v3.CDPResult, time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	res := wp.Process(ctx, url, "cfix.example", "co")
	return res, time.Since(start)
}

// Repeated early-exit probes must return the identical API URL and confidence.
func TestCFixBrowser_EarlyIsReproducible(t *testing.T) {
	srv := cfixFixture(t)
	wp := cfixNewPool(t, 2)
	url := srv.URL + "/early"

	var wantURL string
	var wantConf float64
	var durs []time.Duration
	for i := 0; i < 20; i++ {
		res, d := cfixProbe(t, wp, url, 10*time.Second)
		durs = append(durs, d)
		if !res.Success {
			t.Fatalf("run %d: expected success, got error %q", i, res.Error)
		}
		if i == 0 {
			wantURL, wantConf = res.APIURL, res.Confidence
			continue
		}
		if res.APIURL != wantURL || math.Abs(res.Confidence-wantConf) > 1e-12 {
			t.Fatalf("run %d drifted: url=%q conf=%v; want url=%q conf=%v",
				i, res.APIURL, res.Confidence, wantURL, wantConf)
		}
	}
	t.Logf("early x20: winner=%s conf=%.4f p50=%v p95=%v max=%v",
		wantURL, wantConf, cfixPercentile(durs, 0.50).Round(time.Millisecond),
		cfixPercentile(durs, 0.95).Round(time.Millisecond), durs[len(durs)-1].Round(time.Millisecond))
	if cfixPercentile(durs, 0.95) > 1500*time.Millisecond {
		t.Fatalf("early P95 %v unexpectedly slow", cfixPercentile(durs, 0.95))
	}
}

// Equal-confidence candidates must always resolve to the earliest arrival.
func TestCFixBrowser_TieBreaksToEarliest(t *testing.T) {
	srv := cfixFixture(t)
	wp := cfixNewPool(t, 2)
	url := srv.URL + "/tie"

	var want string
	for i := 0; i < 10; i++ {
		res, _ := cfixProbe(t, wp, url, 10*time.Second)
		if !res.Success {
			t.Fatalf("run %d: expected success, got %q", i, res.Error)
		}
		if !strings.Contains(res.APIURL, "page=1") {
			t.Fatalf("run %d: tie must break to earliest page=1, got %q", i, res.APIURL)
		}
		if i == 0 {
			want = res.APIURL
		} else if res.APIURL != want {
			t.Fatalf("run %d tie winner drifted: %q vs %q", i, res.APIURL, want)
		}
	}
}

// A high-score response that completes just after the window boundary must be
// recovered by the bounded settle instead of reporting "no job API".
func TestCFixBrowser_BoundaryCandidateRecovered(t *testing.T) {
	srv := cfixFixture(t)
	wp := cfixNewPool(t, 2)
	res, d := cfixProbe(t, wp, srv.URL+"/slowboundary", 15*time.Second)
	t.Logf("boundary probe: success=%v url=%s conf=%.3f d=%v err=%q",
		res.Success, res.APIURL, res.Confidence, d.Round(time.Millisecond), res.Error)
	if !res.Success || !strings.Contains(res.APIURL, "/api/slowjobs") {
		t.Fatalf("boundary candidate lost: %+v", res)
	}
	if d > 5*time.Second {
		t.Fatalf("boundary settle made probe too slow: %v", d)
	}
}

// Window-flavor sample latency: candidates arrive early but score below the
// early threshold, so each probe spans the fixed 4s window. P95 must stay under
// the 4.5s budget and P99 under 6s.
func TestCFixBrowser_WindowSampleLatencyBudget(t *testing.T) {
	srv := cfixFixture(t)
	wp := cfixNewPool(t, 3)
	var durs []time.Duration
	for i := 0; i < 21; i++ {
		res, d := cfixProbe(t, wp, srv.URL+"/good", 10*time.Second)
		if !res.Success {
			t.Fatalf("window sample %d failed: %q", i, res.Error)
		}
		durs = append(durs, d)
	}
	p95, p99 := cfixPercentile(durs, 0.95), cfixPercentile(durs, 0.99)
	t.Logf("window sample x21: p95=%v p99=%v max=%v",
		p95.Round(time.Millisecond), p99.Round(time.Millisecond), cfixPercentile(durs, 1).Round(time.Millisecond))
	if p95 > 4500*time.Millisecond {
		t.Fatalf("P95 %v exceeds 4.5s budget", p95)
	}
	if p99 > 6*time.Second {
		t.Fatalf("P99 %v exceeds 6s budget", p99)
	}
}

// The canonical 200-probe lifecycle acceptance: >=20 failures/timeouts, pool
// capacity restored to the initial value afterwards, and the 201st probe gets
// a tab and returns within 5s. All successful early results must agree.
func TestCFixBrowser_200ProbesLifecycle(t *testing.T) {
	srv := cfixFixture(t)
	const capacity = 6
	wp := cfixNewPool(t, capacity)
	initial := wp.AvailableTabs()
	if initial != capacity {
		t.Fatalf("initial available tabs=%d, want %d", initial, capacity)
	}

	const total = 200
	type kind int
	const (
		kEarly kind = iota
		kNavFail
		kNoAPI
		kShortTimeout
	)
	kinds := make([]kind, total)
	for i := 0; i < total; i++ {
		switch {
		case i < 150:
			kinds[i] = kEarly
		case i < 170:
			kinds[i] = kNavFail // 20 fast ERR_UNSAFE_PORT navigation failures
		case i < 190:
			kinds[i] = kNoAPI // 20 full-window misses
		default:
			kinds[i] = kShortTimeout // 10 short-context probes with a recorded candidate
		}
	}

	var (
		mu        sync.Mutex
		durations []time.Duration
		failures  int
		timeoutOK int
		wantURL   string
		wantConf  float64
		drift     []string
	)
	for i, k := range kinds {
		var (
			url     string
			timeout time.Duration
		)
		switch k {
		case kEarly:
			url, timeout = srv.URL+"/early", 10*time.Second
		case kNavFail:
			url, timeout = "http://127.0.0.1:1/never", 10*time.Second
		case kNoAPI:
			url, timeout = srv.URL+"/noapi", 10*time.Second
		case kShortTimeout:
			url, timeout = srv.URL+"/good", 400*time.Millisecond
		}

		res, d := cfixProbe(t, wp, url, timeout)
		mu.Lock()
		durations = append(durations, d)
		switch k {
		case kEarly:
			if !res.Success {
				failures++
			} else if wantURL == "" {
				wantURL, wantConf = res.APIURL, res.Confidence
			} else if res.APIURL != wantURL || math.Abs(res.Confidence-wantConf) > 1e-12 {
				drift = append(drift, fmt.Sprintf("#%d url=%q conf=%v", i, res.APIURL, res.Confidence))
			}
		case kShortTimeout:
			// The 250ms deadline fires while the sub-threshold candidate is
			// already recorded; the timeout terminal path must still return it.
			if res.Success && strings.Contains(res.APIURL, "/api/jobs") {
				timeoutOK++
			} else {
				failures++
				t.Errorf("short-timeout probe #%d did not retain its candidate: success=%v err=%q", i, res.Success, res.Error)
			}
		default:
			if !res.Success {
				failures++
			}
		}
		mu.Unlock()

		if got := wp.AvailableTabs(); got != capacity {
			t.Fatalf("probe #%d (kind=%d): pool available=%d, want %d", i, k, got, capacity)
		}
	}

	p95, p99 := cfixPercentile(durations, 0.95), cfixPercentile(durations, 0.99)
	t.Logf("200 probes: failures=%d timeoutCandidates=%d p95=%v p99=%v max=%v pool=%d/%d winner=%s conf=%.4f drift=%d",
		failures, timeoutOK, p95.Round(time.Millisecond), p99.Round(time.Millisecond),
		cfixPercentile(durations, 1).Round(time.Millisecond), wp.AvailableTabs(), wp.TabCapacity(),
		wantURL, wantConf, len(drift))

	if failures < 20 {
		t.Fatalf("expected >=20 failed probes, got %d", failures)
	}
	if timeoutOK != 10 {
		t.Fatalf("expected all 10 short-context probes to retain candidates, got %d", timeoutOK)
	}
	if len(drift) > 0 {
		shown := drift
		if len(shown) > 5 {
			shown = shown[:5]
		}
		t.Fatalf("result drift across repeated probes: %v", shown)
	}
	if got := wp.AvailableTabs(); got != initial {
		t.Fatalf("after 200 probes available=%d, want initial %d", got, initial)
	}
	if got := wp.TabCapacity(); got != capacity {
		t.Fatalf("tab capacity changed: %d, want %d", got, capacity)
	}

	// 201st probe must acquire a tab and return a result within 5s.
	res, d := cfixProbe(t, wp, srv.URL+"/early", 5*time.Second)
	t.Logf("probe 201: d=%v success=%v url=%s conf=%.3f err=%q pool=%d",
		d.Round(time.Millisecond), res.Success, res.APIURL, res.Confidence, res.Error, wp.AvailableTabs())
	if d > 5*time.Second {
		t.Fatalf("probe 201 took %v, want <=5s", d)
	}
	if !res.Success {
		t.Fatalf("probe 201 failed: %q", res.Error)
	}
	if res.APIURL != wantURL {
		t.Fatalf("probe 201 winner %q != stable winner %q", res.APIURL, wantURL)
	}
}

// Concurrent borrow/return must conserve capacity under contention.
func TestCFixBrowser_ConcurrentPoolConservation(t *testing.T) {
	srv := cfixFixture(t)
	const capacity, workers, perWorker = 4, 8, 25
	wp := cfixNewPool(t, capacity)
	initial := wp.AvailableTabs()

	jobs := make(chan string, workers*perWorker)
	for i := 0; i < workers*perWorker; i++ {
		switch i % 4 {
		case 0:
			jobs <- "navfail"
		case 1:
			jobs <- "noapi"
		default:
			jobs <- "early"
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	var failMu sync.Mutex
	failures := 0
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for kind := range jobs {
				var url string
				var timeout time.Duration
				switch kind {
				case "navfail":
					url, timeout = "http://127.0.0.1:1/never", 10*time.Second
				case "noapi":
					url, timeout = srv.URL+"/noapi", 10*time.Second
				default:
					url, timeout = srv.URL+"/early", 10*time.Second
				}
				res, _ := cfixProbe(t, wp, url, timeout)
				if !res.Success && kind == "early" {
					failMu.Lock()
					failures++
					failMu.Unlock()
					t.Errorf("concurrent early probe failed: %q", res.Error)
				}
			}
		}()
	}
	wg.Wait()

	if got := wp.AvailableTabs(); got != initial {
		t.Fatalf("after concurrent run available=%d, want %d", got, initial)
	}
	if failures != 0 {
		t.Fatalf("%d concurrent early probes failed", failures)
	}

	res, d := cfixProbe(t, wp, srv.URL+"/early", 5*time.Second)
	if d > 5*time.Second || !res.Success {
		t.Fatalf("post-concurrency probe: d=%v success=%v err=%q", d, res.Success, res.Error)
	}
}
