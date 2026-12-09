package main

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A page reached through redirects records every hop, oldest first, in both
// outputs; a page that answers directly renders as before (#29).
func TestRedirectChain(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/old", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/moved", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/moved", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/new", http.StatusFound)
	})
	mux.HandleFunc("/new", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<!doctype html><html lang="en"><head><title>New</title></head><body><h1>New</h1></body></html>`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	opt := Options{Timeout: 5 * time.Second}.withDefaults()
	client := newClient(opt)

	pd := fetchPage(client, srv.URL+"/old", opt)
	if pd.Error != "" {
		t.Fatalf("unexpected error: %s", pd.Error)
	}
	if pd.URL != srv.URL+"/new" || pd.Status != http.StatusOK || pd.Title != "New" {
		t.Fatalf("final page = %s %d %q, want %s/new 200 New", pd.URL, pd.Status, pd.Title, srv.URL)
	}
	want := []RedirectHop{
		{URL: srv.URL + "/old", Status: http.StatusMovedPermanently, Location: "/moved"},
		{URL: srv.URL + "/moved", Status: http.StatusFound, Location: "/new"},
	}
	if !reflect.DeepEqual(pd.Redirects, want) {
		t.Fatalf("redirects = %+v, want %+v", pd.Redirects, want)
	}

	direct := fetchPage(client, srv.URL+"/new", opt)
	if direct.Redirects != nil {
		t.Fatalf("direct page has redirects: %+v", direct.Redirects)
	}

	rep := &Report{Tool: "webmri", Version: "test", Target: srv.URL, Pages: []PageResult{direct.PageResult, pd.PageResult}}
	md := WriteMarkdown(rep)
	wantMD := "## Redirects\n\n| page | redirected from | status | location |\n| --- | --- | ---: | --- |\n" +
		"| " + srv.URL + "/new | " + srv.URL + "/old | 301 | /moved |\n" +
		"| " + srv.URL + "/new | " + srv.URL + "/moved | 302 | /new |\n\n"
	if !strings.Contains(md, wantMD) {
		t.Errorf("redirect section missing or wrong, want:\n%s\nin:\n%s", wantMD, md)
	}
	data, err := WriteJSON(rep)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), `"redirects"`) != 1 {
		t.Errorf("redirects should appear only on the redirected page:\n%s", data)
	}
	if !strings.Contains(string(data), `"location": "/moved"`) || !strings.Contains(string(data), `"status": 301`) {
		t.Errorf("json missing redirect hop:\n%s", data)
	}

	plain := &Report{Tool: "webmri", Version: "test", Target: srv.URL, Pages: []PageResult{direct.PageResult}}
	if md := WriteMarkdown(plain); strings.Contains(md, "## Redirects") {
		t.Errorf("report without redirects gained a section:\n%s", md)
	}
	if data, _ := WriteJSON(plain); strings.Contains(string(data), `"redirects"`) {
		t.Errorf("json without redirects carries the field:\n%s", data)
	}
}

// When the client stops at its redirect limit (five requests), the four hops
// it followed are recorded and the page itself is the redirect it did not
// follow, so its own status and URL show where the chain was cut.
func TestRedirectChainStopsAtLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, r.URL.Path+"x", http.StatusFound)
	}))
	defer srv.Close()
	opt := Options{Timeout: 5 * time.Second}.withDefaults()
	pd := fetchPage(newClient(opt), srv.URL+"/a", opt)
	if pd.Error != "" {
		t.Fatalf("unexpected error: %s", pd.Error)
	}
	if pd.Status != http.StatusFound {
		t.Fatalf("status = %d, want 302 (redirect limit reached)", pd.Status)
	}
	if pd.URL != srv.URL+"/axxxx" {
		t.Fatalf("url = %s, want %s/axxxx", pd.URL, srv.URL)
	}
	if len(pd.Redirects) != 4 {
		t.Fatalf("got %d hops, want 4: %+v", len(pd.Redirects), pd.Redirects)
	}
	if pd.Redirects[0].URL != srv.URL+"/a" || pd.Redirects[3].Location != "/axxxx" {
		t.Fatalf("unexpected hops: %+v", pd.Redirects)
	}
}
