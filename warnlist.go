package warnlist

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/alecthomas/mph"
	iradix "github.com/hashicorp/go-immutable-radix/v2"
)

type Warnlist interface {
	Add(key string)
	Contains(key string) bool
	Close() error
	Len() int
	Open()
}

// snapshot is one complete, immutable version of the warnlist. A refresh builds
// a brand new snapshot off to the side and only publishes it through an atomic
// pointer after the whole build (including Close) succeeded. Queries load the
// pointer once and then read only that snapshot, so they can never observe a
// half-built or empty list.
type snapshot struct {
	warnlist Warnlist
	size     int
	gen      int64
}

func NewWarnlist() Warnlist {
	b := &GoMapWarnlist{}
	b.Open()
	return b
}

func NewRadixWarnlist() Warnlist {
	b := &RadixWarnlist{}
	b.Open()
	return b
}

type RadixWarnlist struct {
	warnlist *iradix.Tree[int]
}

func (r *RadixWarnlist) Add(key string) {
	// Add the domain in reverse so we can pretend it's a prefix.
	r.warnlist, _, _ = r.warnlist.Insert(reverseDomainBytes(key), 1)
}

func (r *RadixWarnlist) Contains(key string) bool {
	keyR := reverseDomainBytes(key)

	m, _, ok := r.warnlist.Root().LongestPrefix(keyR)
	if !ok {
		return false
	}
	return isFullPrefixMatchBytes(keyR, m)
}

func (r *RadixWarnlist) Close() error {
	// Nothing to do to close an iradix
	return nil
}

func (r *RadixWarnlist) Len() int {
	return r.warnlist.Len()
}

func (r *RadixWarnlist) Open() {
	tree := iradix.New[int]()
	r.warnlist = tree
}

// Go Map

type GoMapWarnlist struct {
	warnlist map[string]struct{}
}

func (m *GoMapWarnlist) Add(key string) {
	m.warnlist[key] = struct{}{}
}

func (m *GoMapWarnlist) Contains(key string) bool {
	_, ok := m.warnlist[key]
	return ok
}

func (m *GoMapWarnlist) Close() error {
	// Nothing to do to close a map
	return nil
}

func (m *GoMapWarnlist) Len() int {
	return len(m.warnlist)
}

func (m *GoMapWarnlist) Open() {
	m.warnlist = make(map[string]struct{})
}

// MPH

type MPHWarnlist struct {
	warnlist *mph.CHD
	builder  *mph.CHDBuilder
}

func (m *MPHWarnlist) Add(key string) {
	m.builder.Add([]byte(key), []byte(""))
}

func (m *MPHWarnlist) Contains(key string) bool {
	hit := m.warnlist.Get([]byte(key))
	return hit != nil
}

func (m *MPHWarnlist) Close() error {
	warnlist, err := m.builder.Build()
	if err != nil {
		if strings.Contains(err.Error(), "failed to find a collision-free hash function") {
			// Special case where there are 2^n objects in the mph warnlist
			m.Add("some.bogus")
			msg := "when using the MPH backend, the number of items must not be a power of 2. The domain \"some.bogus\" has been added to allow building the cache."
			log.Warning(msg)
			warnlist, err = m.builder.Build()
		}
	}
	m.builder = nil
	m.warnlist = warnlist

	return err
}

func (m *MPHWarnlist) Len() int {
	return m.warnlist.Len()
}

func (m *MPHWarnlist) Open() {
	m.builder = mph.Builder()
}

// buildCacheFromSource parses the configured source and builds a complete
// warnlist snapshot. It never touches published state: the caller atomically
// publishes the returned snapshot only after success. An error is returned when
// the source cannot be opened, returns a non-200 status, the read fails part
// way through, building the backend fails, or ctx is cancelled.
func buildCacheFromSource(ctx context.Context, options PluginOptions) (*snapshot, error) {
	// Print a log message with the time it took to build the cache
	defer logTime("Building warnlist cache took %s", time.Now())

	var warnlist Warnlist
	if options.MatchSubdomains {
		// Label-boundary suffix map: same subdomain semantics as the radix
		// backend but linear build with far fewer allocations, which is what
		// makes the 50k-entry full-refresh budget robust.
		warnlist = NewSuffixMapWarnlist()
	} else {
		warnlist = NewWarnlist()
	}

	reader, closer, err := openDomainSource(ctx, options.DomainSource, options.DomainSourceType)
	if err != nil {
		return nil, err
	}
	defer closer.Close() //nolint:errcheck

	err = scanDomains(ctx, reader, options.FileFormat, func(domain string) error {
		warnlist.Add(domain)
		// Stop adding as soon as the refresh is cancelled; the partially built
		// list is discarded and never published.
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}

	if err := warnlist.Close(); err != nil {
		return nil, err
	}

	log.Infof("added %d domains to warnlist", warnlist.Len())
	return &snapshot{warnlist: warnlist, size: warnlist.Len()}, nil
}

// buildCacheFromFile preserves the baseline builder signature for callers and
// tests that only need the built Warnlist.
func buildCacheFromFile(options PluginOptions) (Warnlist, error) {
	snap, err := buildCacheFromSource(context.Background(), options)
	if err != nil {
		return nil, err
	}
	return snap.warnlist, nil
}

// rebuildWarnlist is the baseline one-shot reload entry point, now backed by
// the atomic refresh coordinator. It builds a complete new version off to the
// side and swaps it in only on success; on failure the currently served
// snapshot and all its metrics stay consistent.
func rebuildWarnlist(wp *WarnlistPlugin) {
	wp.ensureRuntime()
	wp.refresh()
}

// isFullPrefixMatch is a radix helper to determine if the prefix match is valid.
func isFullPrefixMatch(input string, match string) bool {
	// Either we matched the full input,
	// or this is a subdomain, so the next character should be ".".
	return len(input) == len(match) || string(input[len(match)]) == "."
}

// isFullPrefixMatchBytes is the allocation-free variant used on the query path.
func isFullPrefixMatchBytes(input, match []byte) bool {
	return len(input) == len(match) || input[len(match)] == '.'
}

// Prints the elapsed time in the pre-formatted message
func logTime(msg string, since time.Time) {
	elapsed := time.Since(since)
	msg = fmt.Sprintf(msg, elapsed)
	log.Info(msg)
}

// reverseString returns a reversed representation of the input, including unicode.
// Shamelessly taken from https://stackoverflow.com/a/34521190
func reverseString(s string) string {
	size := len(s)
	buf := make([]byte, size)
	for start := 0; start < size; {
		r, n := utf8.DecodeRuneInString(s[start:])
		start += n
		utf8.EncodeRune(buf[size-start:], r)
	}
	return string(buf)
}

// reverseDomainBytes is the byte-slice form of reverseString, avoiding the
// intermediate string and the string-to-[]byte conversion on the hot query path.
func reverseDomainBytes(s string) []byte {
	size := len(s)
	buf := make([]byte, size)
	for start := 0; start < size; {
		r, n := utf8.DecodeRuneInString(s[start:])
		start += n
		utf8.EncodeRune(buf[size-start:], r)
	}
	return buf
}
