package warnlist

import "strings"

// SuffixMapWarnlist is the subdomain-matching backend used by the plugin. It
// stores every listed domain (canonicalised with a trailing dot) in a map and
// answers a query by exact match plus a walk over the query's label boundaries:
// a listed domain matches when it is the query itself or one of its parent
// domains at a label boundary.
//
// The matching semantics are identical to RadixWarnlist (a look-alike suffix
// such as "devil.com" for a listed "evil.com" must not match), but construction
// is O(n) map inserts instead of the immutable radix's copy-on-write path with
// millions of node allocations. At 50k entries this keeps a full refresh well
// under the two-second budget even in a fresh process with the default GC, and
// the query path allocates no reversed strings or tree nodes.
type SuffixMapWarnlist struct {
	names map[string]struct{}
}

// NewSuffixMapWarnlist returns an open suffix-map warnlist.
func NewSuffixMapWarnlist() Warnlist {
	b := &SuffixMapWarnlist{}
	b.Open()
	return b
}

// canonicalDomain normalises a domain to the global-origin form with a single
// trailing dot, matching the normalization applied while parsing sources.
func canonicalDomain(domain string) string {
	if domain == "" || strings.HasSuffix(domain, ".") {
		return domain
	}
	return domain + "."
}

func (m *SuffixMapWarnlist) Add(key string) {
	m.names[canonicalDomain(key)] = struct{}{}
}

func (m *SuffixMapWarnlist) Contains(key string) bool {
	query := canonicalDomain(key)

	if _, ok := m.names[query]; ok {
		return true
	}

	// Every '.' separates labels. The suffix immediately following a dot is a
	// candidate parent domain; this is the label-boundary rule that rejects
	// look-alike suffixes (e.g. "devil.com" vs listed "evil.com").
	for i := 0; i < len(query); i++ {
		if query[i] != '.' {
			continue
		}
		parent := query[i+1:]
		if parent == "" {
			// Trailing root dot: no further parent.
			continue
		}
		if _, ok := m.names[parent]; ok {
			return true
		}
	}
	return false
}

func (m *SuffixMapWarnlist) Close() error {
	// Nothing to close for a map.
	return nil
}

func (m *SuffixMapWarnlist) Len() int {
	return len(m.names)
}

func (m *SuffixMapWarnlist) Open() {
	m.names = make(map[string]struct{})
}
