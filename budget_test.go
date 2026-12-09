package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// slowSiteServer serves a fast landing page that links to pages that each
// take far longer than any test budget, unless the client goes away.
func slowSiteServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		var links strings.Builder
		for i := 0; i < 6; i++ {
			fmt.Fprintf(&links, `<a href="/slow/%d">slow %d</a>`, i, i)
		}
		fmt.Fprintf(w, `<!doctype html><html><head><title>Home</title></head><body><h1>Home</h1>%s</body></html>`, links.String())
	})
	mux.HandleFunc("/slow/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><title>Slow</title></head><body>slow</body></html>`)
	})
	return httptest.NewServer(mux)
}

func TestScanMaxTimeReturnsPartialReport(t *testing.T) {
	srv := slowSiteServer(t)
	defer srv.Close()
	opt := testOpts()
	opt.Concurrency = 2
	opt.MaxTime = 400 * time.Millisecond

	began := time.Now()
	rep, err := Scan(srv.URL+"/", opt)
	elapsed := time.Since(began)

	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("scan took %v, want it to stop near the 400ms budget", elapsed)
	}
	if len(rep.Pages) != 1 || rep.Pages[0].Title != "Home" || rep.Pages[0].Error != "" {
		t.Fatalf("want only the landing page, got %+v", rep.Pages)
	}
	var note string
	for _, n := range rep.Notes {
		if strings.Contains(n, "-max-time") {
			note = n
		}
	}
	if !strings.Contains(note, "partial report of the 1 page(s)") {
		t.Fatalf("missing budget note, notes: %q", rep.Notes)
	}
	if md := WriteMarkdown(rep); !strings.Contains(md, "-max-time 400ms") {
		t.Fatal("budget note missing from Markdown report")
	}
}

func TestScanMaxTimeNotReachedAddsNoNote(t *testing.T) {
	srv := fixtureServer(t)
	defer srv.Close()
	opt := testOpts()
	opt.MaxTime = time.Minute

	rep, err := Scan(srv.URL+"/", opt)

	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Pages) < 2 {
		t.Fatalf("expected a normal crawl, got %d pages", len(rep.Pages))
	}
	for _, n := range rep.Notes {
		if strings.Contains(n, "-max-time") {
			t.Fatalf("unexpected budget note: %q", n)
		}
	}
}

func TestBudgetTransportRefusesAfterDeadline(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer srv.Close()
	budget := newScanBudget(time.Now().Add(-time.Second), time.Millisecond)
	client := newClient(Options{Timeout: time.Second, budget: budget}.withDefaults())

	_, _, _, err := get(client, srv.URL, defaultUA)

	if err == nil || !strings.Contains(err.Error(), errScanBudget.Error()) {
		t.Fatalf("want budget error, got %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("request reached the server %d time(s) after the deadline", n)
	}
	if !budget.hit.Load() {
		t.Fatal("budget not marked as hit")
	}
}
