package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestRobotsPrecedence(t *testing.T) {
	data := []byte(`# comment
User-agent: *
Disallow: /private
Allow: /private/public
Disallow: /tmp # trailing comment

User-agent: otherbot
Disallow: /
`)
	r := parseRobots(data, defaultUA)
	cases := map[string]bool{
		"https://x.test/":                 true,
		"https://x.test/about":            true,
		"https://x.test/private":          false,
		"https://x.test/private/secret":   false,
		"https://x.test/private/public":   true,
		"https://x.test/private/public/a": true,
		"https://x.test/tmp/a?x=1":        false,
	}
	for u, want := range cases {
		if got := r.allowed(u); got != want {
			t.Errorf("allowed(%s) = %v, want %v", u, got, want)
		}
	}
}

func TestRobotsOwnGroupWinsOverStar(t *testing.T) {
	data := []byte("User-agent: *\nDisallow: /\n\nUser-agent: WebMRI\nDisallow: /admin\n")
	r := parseRobots(data, defaultUA)
	if !r.allowed("https://x.test/about") || r.allowed("https://x.test/admin/x") {
		t.Errorf("webmri group should replace the * group: %+v", r)
	}
	r = parseRobots(data, "custom-agent/1.0")
	if r.allowed("https://x.test/about") {
		t.Errorf("an unnamed agent should fall back to the * group")
	}
}

func TestRobotsEmptyAndMissing(t *testing.T) {
	var none *robotsRules
	if !none.allowed("https://x.test/anything") {
		t.Error("nil rules must allow everything")
	}
	if r := parseRobots(nil, defaultUA); !r.allowed("https://x.test/a") {
		t.Error("empty robots.txt must allow everything")
	}
	if r := parseRobots([]byte("User-agent: *\nDisallow:\n"), defaultUA); !r.allowed("https://x.test/a") {
		t.Error("an empty Disallow allows everything")
	}
	if r := parseRobots([]byte("User-agent: a\nUser-agent: *\nDisallow: /x\n"), defaultUA); r.allowed("https://x.test/x") {
		t.Error("consecutive User-agent lines share one group")
	}
}

func TestScanSkipsRobotsDisallowed(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	mux := http.NewServeMux()
	page := func(body string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hits[r.URL.Path]++
			mu.Unlock()
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprintf(w, "<html lang=en><head><title>t</title></head><body><h1>x</h1>%s</body></html>", body)
		}
	}
	mux.HandleFunc("/", page(`<a href="/open">o</a><a href="/private/a">p</a><a href="/private/public/b">b</a>`))
	mux.HandleFunc("/open", page(""))
	mux.HandleFunc("/private/a", page(""))
	mux.HandleFunc("/private/public/b", page(""))
	mux.HandleFunc("/robots.txt", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "User-agent: *\nDisallow: /private\nAllow: /private/public\n")
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	if _, err := Scan(srv.URL+"/", testOpts()); err != nil {
		t.Fatal(err)
	}
	if hits["/private/a"] != 0 {
		t.Errorf("/private/a was fetched despite Disallow")
	}
	if hits["/open"] != 1 || hits["/private/public/b"] != 1 {
		t.Errorf("allowed pages not fetched once each: %v", hits)
	}

	// Without robots.txt everything is crawled.
	hits = map[string]int{}
	mux2 := http.NewServeMux()
	mux2.HandleFunc("/", page(`<a href="/private/a">p</a>`))
	mux2.HandleFunc("/private/a", page(""))
	srv2 := httptest.NewServer(mux2)
	defer srv2.Close()
	if _, err := Scan(srv2.URL+"/", testOpts()); err != nil {
		t.Fatal(err)
	}
	if hits["/private/a"] != 1 {
		t.Errorf("with no robots.txt /private/a should be fetched: %v", hits)
	}
}
