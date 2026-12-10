package delivery

import (
	"sync"
	"time"
)

// DefaultDedupMaxEntries bounds the number of remembered delivery IDs so the
// receiver-side cache can never grow without limit.
const DefaultDedupMaxEntries = 1 << 16

// DefaultDedupTTL is how long a delivery ID is remembered. Retry windows are
// bounded to a couple of seconds, so minutes are far beyond any legitimate
// retry while keeping the cache bounded.
const DefaultDedupTTL = 10 * time.Minute

// Dedup is a bounded, concurrency-safe idempotency cache for delivery IDs.
//
// A receiver calls Remember for every incoming delivery that carries a stable
// DeliveryID. The first occurrence returns true and the message may be
// processed; repeated occurrences (retries of the same logical delivery)
// return false and must be acknowledged without executing the message again.
type Dedup struct {
	mu   sync.Mutex
	seen map[string]int64 // delivery id -> expiry unix nano
	max  int
	ttl  time.Duration
	now  func() time.Time
}

// NewDedup creates a Dedup with the given max entries and TTL. Non-positive
// values fall back to the defaults.
func NewDedup(maxEntries int, ttl time.Duration) *Dedup {
	if maxEntries <= 0 {
		maxEntries = DefaultDedupMaxEntries
	}
	if ttl <= 0 {
		ttl = DefaultDedupTTL
	}
	return &Dedup{
		seen: make(map[string]int64),
		max:  maxEntries,
		ttl:  ttl,
		now:  time.Now,
	}
}

// Remember records id and reports whether it is the first occurrence. It is
// safe for concurrent use. An empty id is never deduplicated so legacy
// messages keep their original behavior.
func (d *Dedup) Remember(id string) bool {
	if id == "" {
		return true
	}

	now := d.now().UnixNano()

	d.mu.Lock()
	defer d.mu.Unlock()

	if expiry, ok := d.seen[id]; ok && expiry > now {
		return false
	}

	d.seen[id] = now + int64(d.ttl)

	// Keep the cache bounded: sweep expired entries first, then evict the
	// entry with the earliest expiry if still over capacity.
	if len(d.seen) > d.max {
		d.sweepLocked(now)
		for len(d.seen) > d.max {
			d.evictOldestLocked()
		}
	}
	return true
}

// Len returns the number of tracked IDs (mainly for tests).
func (d *Dedup) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.seen)
}

func (d *Dedup) sweepLocked(now int64) {
	for id, expiry := range d.seen {
		if expiry <= now {
			delete(d.seen, id)
		}
	}
}

func (d *Dedup) evictOldestLocked() {
	oldestID := ""
	var oldestExpiry int64
	first := true
	for id, expiry := range d.seen {
		if first || expiry < oldestExpiry {
			oldestID = id
			oldestExpiry = expiry
			first = false
		}
	}
	if oldestID != "" {
		delete(d.seen, oldestID)
	}
}
