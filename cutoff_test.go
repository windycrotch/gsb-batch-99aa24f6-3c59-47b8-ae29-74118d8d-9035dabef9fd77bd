package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// errTransport is a RoundTripper that always fails with the same error.
type errTransport struct{ err error }

func (t errTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, t.err }

// blockTransport waits until the request context is done, then reports the
// context's cancellation — like a slow server whose request the budget
// deadline cancels.
type blockTransport struct{}

func (blockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestBudgetTransportPassesThroughGenuineError(t *testing.T) {
	boom := errors.New("connection reset by peer")
	budget := newScanBudget(time.Now(), time.Minute)
	bt := &budgetTransport{base: errTransport{boom}, budget: budget}
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	_, err := bt.RoundTrip(req)

	if !errors.Is(err, boom) {
		t.Fatalf("genuine error rewritten: %v", err)
	}
	if errors.Is(err, errScanBudget) {
		t.Fatal("genuine error misclassified as budget cut")
	}
	if budget.hit.Load() {
		t.Fatal("genuine error must not mark the budget as hit")
	}
}

func TestBudgetTransportCutIsClassifiedByCause(t *testing.T) {
	budget := newScanBudget(time.Now(), 50*time.Millisecond)
	bt := &budgetTransport{base: blockTransport{}, budget: budget}
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	_, err := bt.RoundTrip(req)

	if !errors.Is(err, errScanBudget) {
		t.Fatalf("deadline-cancelled request should surface as errScanBudget, got %v", err)
	}
	if !budget.hit.Load() {
		t.Fatal("budget cut did not mark the budget as hit")
	}
}

// resetServer serves one good page and one page whose connection dies.
func resetServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Home</title></head><body><a href="/broken">broken</a></body></html>`)
	})
	mux.HandleFunc("/broken", func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("server does not support hijacking")
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close() // client sees a genuine transport error
	})
	return httptest.NewServer(mux)
}

func TestScanGenuineFailureWithBudgetStaysInReport(t *testing.T) {
	srv := resetServer(t)
	defer srv.Close()
	opt := testOpts()
	opt.MaxTime = time.Minute // generous: never cuts anything

	rep, err := Scan(srv.URL+"/", opt)

	if err != nil {
		t.Fatal(err)
	}
	var broken *PageResult
	for i := range rep.Pages {
		if strings.HasSuffix(rep.Pages[i].URL, "/broken") {
			broken = &rep.Pages[i]
		}
	}
	if broken == nil || broken.Error == "" {
		t.Fatalf("genuine failure missing from report: %+v", rep.Pages)
	}
	for _, n := range rep.Notes {
		if strings.Contains(n, "-max-time") {
			t.Fatalf("budget never cut anything, but note appeared: %q", n)
		}
	}
}

// mixedSiteServer serves a fast index linking to fast pages and to pages
// that block until the client goes away.
func mixedSiteServer(t *testing.T, fast, slow int) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		var links strings.Builder
		for i := 0; i < fast; i++ {
			fmt.Fprintf(&links, `<a href="/fast/%d">f</a>`, i)
		}
		for i := 0; i < slow; i++ {
			fmt.Fprintf(&links, `<a href="/slow/%d">s</a>`, i)
		}
		fmt.Fprintf(w, `<!doctype html><html><head><title>Home</title></head><body>%s</body></html>`, links.String())
	})
	mux.HandleFunc("/fast/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, `<!doctype html><html><head><title>Fast</title></head><body>fast</body></html>`)
	})
	mux.HandleFunc("/slow/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Slow</title></head><body>slow</body></html>`)
	})
	return httptest.NewServer(mux)
}

func budgetNote(rep *Report) string {
	for _, n := range rep.Notes {
		if strings.Contains(n, "-max-time") {
			return n
		}
	}
	return ""
}

func pageURLs(rep *Report) []string {
	out := make([]string, 0, len(rep.Pages))
	for _, p := range rep.Pages {
		out = append(out, p.URL)
	}
	sort.Strings(out)
	return out
}

// The deadline lands mid-batch: completed pages are kept, interrupted ones
// dropped, and repeated runs produce identical reports.
func TestScanCutoffBoundaryIsCleanAndStable(t *testing.T) {
	srv := mixedSiteServer(t, 4, 4)
	defer srv.Close()
	opt := testOpts()
	opt.Concurrency = 8 // every queued page starts at once
	opt.MaxTime = 500 * time.Millisecond

	var wantPages []string
	var wantNote string
	for run := 0; run < 3; run++ {
		rep, err := Scan(srv.URL+"/", opt)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range rep.Pages {
			if p.Error != "" {
				t.Fatalf("run %d: interrupted page surfaced as failure: %s: %s", run, p.URL, p.Error)
			}
			if strings.Contains(p.URL, "/slow/") {
				t.Fatalf("run %d: interrupted page kept in report: %s", run, p.URL)
			}
		}
		if len(rep.Pages) != 5 { // index + 4 fast pages
			t.Fatalf("run %d: want 5 pages, got %d: %v", run, len(rep.Pages), pageURLs(rep))
		}
		note := budgetNote(rep)
		if !strings.Contains(note, "partial report of the 5 page(s)") {
			t.Fatalf("run %d: missing or wrong partial-result note: %q", run, note)
		}
		got := pageURLs(rep)
		if run == 0 {
			wantPages, wantNote = got, note
			continue
		}
		if strings.Join(got, "\n") != strings.Join(wantPages, "\n") || note != wantNote {
			t.Fatalf("run %d differs from run 0:\npages: %v\nnote: %q", run, got, note)
		}
	}
}

// After the deadline no new request may reach the server, and the scan must
// be ready to exit within 500ms of the cutoff.
func TestScanCutoffStopsRequestsAndExitsPromptly(t *testing.T) {
	srv := mixedSiteServer(t, 0, 8)
	defer srv.Close()
	var mu sync.Mutex
	var arrivals []time.Time
	inner := srv.Config.Handler
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		arrivals = append(arrivals, time.Now())
		mu.Unlock()
		inner.ServeHTTP(w, r)
	})

	opt := testOpts()
	opt.Concurrency = 8
	opt.MaxTime = 400 * time.Millisecond

	began := time.Now()
	rep, err := Scan(srv.URL+"/", opt)
	elapsed := time.Since(began)
	deadline := began.Add(opt.MaxTime)

	if err != nil {
		t.Fatal(err)
	}
	if over := time.Since(deadline); over > 500*time.Millisecond {
		t.Fatalf("scan returned %v after the deadline, want <= 500ms", over)
	}
	if elapsed < opt.MaxTime {
		t.Fatalf("scan returned after %v, before its own %v budget — slow pages leaked?", elapsed, opt.MaxTime)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, at := range arrivals {
		if at.After(deadline.Add(50 * time.Millisecond)) {
			t.Fatalf("request reached the server at %v, %v after the deadline", at, at.Sub(deadline))
		}
	}
	if len(rep.Pages) != 1 { // only the index completed
		t.Fatalf("want only the index page, got %v", pageURLs(rep))
	}
	if budgetNote(rep) == "" {
		t.Fatal("partial-result note missing")
	}
}

// The sitemap fetch shares the scan's deadline: a sitemap that hangs past
// the budget is cancelled at the cutoff and must not stall the scan. Here
// the hang eats the whole budget before any page fetch, so the report is
// empty but must carry the partial-result note.
func TestScanCutoffDuringSitemapFetch(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Home</title></head><body>home</body></html>`)
	})
	mux.HandleFunc("/robots.txt", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "User-agent: *\nAllow: /\nSitemap: /sitemap.xml\n")
	})
	mux.HandleFunc("/sitemap.xml", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	opt := testOpts()
	opt.MaxTime = 400 * time.Millisecond
	began := time.Now()
	rep, err := Scan(srv.URL+"/", opt)
	elapsed := time.Since(began)

	if err != nil {
		t.Fatal(err)
	}
	if elapsed > opt.MaxTime+500*time.Millisecond {
		t.Fatalf("scan took %v, want it to end near the %v budget", elapsed, opt.MaxTime)
	}
	for _, p := range rep.Pages {
		if p.Error != "" {
			t.Fatalf("cutoff surfaced as a failed page: %s: %s", p.URL, p.Error)
		}
	}
	if budgetNote(rep) == "" {
		t.Fatal("partial-result note missing after sitemap cutoff")
	}
}

// A sitemap that is merely slow — but answers inside the budget — must not
// disturb the scan at all.
func TestScanSlowSitemapWithinBudget(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Home</title></head><body>home</body></html>`)
	})
	srv := httptest.NewServer(mux)
	mux.HandleFunc("/sitemap.xml", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
			<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
			<url><loc>%s/</loc></url>
			</urlset>`, srv.URL)
	})

	opt := testOpts()
	opt.MaxTime = 10 * time.Second
	rep, err := Scan(srv.URL+"/", opt)

	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Pages) != 1 || rep.Pages[0].Error != "" {
		t.Fatalf("index page lost or marked failed: %+v", rep.Pages)
	}
	if note := budgetNote(rep); note != "" {
		t.Fatalf("budget never cut anything, but note appeared: %q", note)
	}
}

// Stylesheet fetches share the deadline too: a stylesheet that hangs past
// the budget must not stall the report.
func TestScanCutoffDuringStylesheetFetch(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Home</title>
			<link rel="stylesheet" href="/site.css"></head><body>home</body></html>`)
	})
	mux.HandleFunc("/site.css", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	opt := testOpts()
	opt.NoCrawl = true
	opt.MaxTime = 400 * time.Millisecond
	began := time.Now()
	rep, err := Scan(srv.URL+"/", opt)
	elapsed := time.Since(began)

	if err != nil {
		t.Fatal(err)
	}
	if elapsed > opt.MaxTime+500*time.Millisecond {
		t.Fatalf("scan took %v, want it to end near the %v budget", elapsed, opt.MaxTime)
	}
	if len(rep.Pages) != 1 || rep.Pages[0].Error != "" {
		t.Fatalf("index page lost or marked failed: %+v", rep.Pages)
	}
	if budgetNote(rep) == "" {
		t.Fatal("partial-result note missing after stylesheet cutoff")
	}
}

// bigSiteServer serves an index linking to n pages that each take about
// 20ms to answer.
func bigSiteServer(t *testing.T, n int) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		var links strings.Builder
		for i := 0; i < n; i++ {
			fmt.Fprintf(&links, `<a href="/p/%d">p%d</a>`, i, i)
		}
		fmt.Fprintf(w, `<!doctype html><html><head><title>Big</title></head><body>%s</body></html>`, links.String())
	})
	mux.HandleFunc("/p/", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, `<!doctype html><html><head><title>Page %s</title></head><body>%s</body></html>`, r.URL.Path, r.URL.Path)
	})
	return httptest.NewServer(mux)
}

// 200 pages at ~20ms each with concurrency 16 must finish well within 3s.
func TestScanPerf200Pages(t *testing.T) {
	if testing.Short() {
		t.Skip("perf test")
	}
	srv := bigSiteServer(t, 200)
	defer srv.Close()
	opt := testOpts()
	opt.MaxPages = 201 // index + 200 pages
	opt.Concurrency = 16

	for run := 0; run < 3; run++ {
		began := time.Now()
		rep, err := Scan(srv.URL+"/", opt)
		elapsed := time.Since(began)
		if err != nil {
			t.Fatal(err)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("run %d: 200-page scan took %v, want <= 3s", run, elapsed)
		}
		if len(rep.Pages) != 201 {
			t.Fatalf("run %d: want 201 pages, got %d", run, len(rep.Pages))
		}
		for _, p := range rep.Pages {
			if p.Error != "" {
				t.Fatalf("run %d: unexpected failure: %s: %s", run, p.URL, p.Error)
			}
		}
		if note := budgetNote(rep); note != "" {
			t.Fatalf("run %d: no budget was set, but note appeared: %q", run, note)
		}
	}
}
