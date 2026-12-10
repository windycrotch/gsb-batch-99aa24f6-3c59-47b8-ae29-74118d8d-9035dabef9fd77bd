package warnlist

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestSuffixMapContainsMatchesRadixSemantics(t *testing.T) {
	testCases := []struct {
		domain string
		hit    bool
		name   string
	}{
		{name: "listed exact without dot", domain: "example.org", hit: true},
		{name: "listed exact with trailing dot", domain: "example.org.", hit: true},
		{name: "unlisted", domain: "this-is-ok.org", hit: false},
		{name: "subdomain", domain: "very.evil.com", hit: true},
		{name: "deep subdomain", domain: "oh.so.very.evil.com", hit: true},
		{name: "subdomain with trailing dot", domain: "oh.so.very.evil.com.", hit: true},
		{name: "look-alike suffix is not matched", domain: "devil.com", hit: false},
		{name: "look-alike substring is not matched", domain: "evil.com.org", hit: false},
		{name: "parent of a listed domain is not matched", domain: "com", hit: false},
		{name: "empty query", domain: "", hit: false},
	}

	list := NewSuffixMapWarnlist()
	for _, d := range testWarnlist {
		list.Add(d)
	}
	if err := list.Close(); err != nil {
		t.Fatalf("closing suffix map: %v", err)
	}
	if got := list.Len(); got != len(testWarnlist) {
		t.Fatalf("Len = %d, want %d", got, len(testWarnlist))
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := list.Contains(tc.domain); !cmp.Equal(tc.hit, got) {
				t.Fatalf("Contains(%q) = %v, want %v", tc.domain, got, tc.hit)
			}
		})
	}
}

func TestSuffixMapBuildFromNormalizedSource(t *testing.T) {
	// Domains as parsed from a text source already carry the trailing dot.
	list := NewSuffixMapWarnlist()
	for _, d := range []string{"a.example.org.", "b.evil.com."} {
		list.Add(d)
	}
	_ = list.Close()

	cases := map[string]bool{
		"a.example.org.":         true,
		"x.a.example.org.":       true,
		"b.evil.com.":            true,
		"deep.x.b.evil.com.":     true,
		"evil.com.":              false, // evil.com itself was not listed; only b.evil.com
		"nota.example.org.":      false,
		"a.example.org.evil.com": false,
	}
	for domain, want := range cases {
		if got := list.Contains(domain); got != want {
			t.Errorf("Contains(%q) = %v, want %v", domain, got, want)
		}
	}
}
