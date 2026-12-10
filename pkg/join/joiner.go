package join

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// numShards is the number of independent hash buckets for join state. The hot
// path for a single partition only touches one shard per join key; sharding
// keeps concurrent topic-partition workers from serializing on one map.
const numShards = 256

// Entry is the durable/WAL representation of one retained input record. It is
// also the DTO replayed during recovery. The in-memory hot path stores the
// slimmer record type inside buckets; Entry values are only assembled for a
// commit frame and are not retained by the Joiner.
type Entry struct {
	Seq    uint64         `json:"seq"`
	Clause string         `json:"clause"`
	Side   string         `json:"side"` // "L" or "R"
	JK     string         `json:"jk"`   // full join-key map key (clause-prefixed)
	Coord  Coord          `json:"coord"`
	Time   time.Time      `json:"time"`
	Data   map[string]any `json:"data"`
}

// record is the compact hot-path state kept in a join bucket. It carries only
// what matching, result identity and windowing need.
type record struct {
	seq   uint64
	coord Coord
	ts    time.Time
	data  map[string]any
}

// Bucket holds the left/right records for one (clause, join-key) value.
type Bucket struct {
	mu    sync.RWMutex
	left  []*record
	right []*record
}

func (b *Bucket) snapshot(sideName string) []*record {
	b.mu.RLock()
	defer b.mu.RUnlock()
	src := b.left
	if sideName == "R" {
		src = b.right
	}
	out := make([]*record, len(src))
	copy(out, src)
	return out
}

func (b *Bucket) append(r *record, side side) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if side == sideLeft {
		b.left = append(b.left, r)
	} else {
		b.right = append(b.right, r)
	}
}

// shard is a lock-protected map of join-key buckets.
type shard struct {
	mu      sync.RWMutex
	buckets map[string]*Bucket
}

func (s *shard) get(jk string) *Bucket {
	s.mu.RLock()
	b := s.buckets[jk]
	s.mu.RUnlock()
	if b != nil {
		return b
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if b = s.buckets[jk]; b != nil {
		return b
	}
	b = &Bucket{}
	s.buckets[jk] = b
	return b
}

// Joiner is the deterministic in-memory stream join state machine.
//
// A Joiner is safe for concurrent use. Its Apply method is the measured event
// processing hot path: it performs no disk or network I/O and never logs per
// event. Durability and delivery are orchestrated by Runtime.
type Joiner struct {
	plan Plan

	shards [numShards]shard

	// seen coordinates of every accepted event (including recovered ones),
	// so duplicate delivery — in-process or after replay — is a no-op. Using
	// the struct Coord as the map key avoids per-key string backing memory.
	seenMu sync.RWMutex
	seen   map[Coord]struct{}

	nextSeq atomic.Uint64
}

// NewJoiner builds an empty Joiner for plan.
func NewJoiner(plan Plan) *Joiner {
	j := &Joiner{plan: plan, seen: make(map[Coord]struct{})}
	for i := range j.shards {
		j.shards[i].buckets = make(map[string]*Bucket)
	}
	return j
}

// Plan returns the join plan.
func (j *Joiner) Plan() Plan { return j.plan }

// HasCoord reports whether the coordinate has already been accepted.
func (j *Joiner) HasCoord(c Coord) bool {
	j.seenMu.RLock()
	_, ok := j.seen[c]
	j.seenMu.RUnlock()
	return ok
}

func (j *Joiner) markSeen(c Coord) bool {
	j.seenMu.Lock()
	defer j.seenMu.Unlock()
	if _, ok := j.seen[c]; ok {
		return false
	}
	j.seen[c] = struct{}{}
	return true
}

func shardIndex(jk string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(jk))
	return h.Sum32() % numShards
}

func (j *Joiner) shardFor(jk string) *shard {
	return &j.shards[shardIndex(jk)]
}

// topicBindings returns every clause/side binding for topic. A two-topic
// service has exactly one binding; multi-way plans may have several.
func (j *Joiner) topicBindings(topic string) []topicClause {
	var out []topicClause
	for i := range j.plan.Clauses {
		c := &j.plan.Clauses[i]
		if c.LeftTopic == topic {
			out = append(out, topicClause{clause: c, side: sideLeft, keys: c.LeftKeys})
		}
		if c.RightTopic == topic {
			out = append(out, topicClause{clause: c, side: sideRight, keys: c.RightKeys})
		}
	}
	return out
}

// Apply processes one event and returns the join results newly produced by
// this event (one per matching counterpart pair that meets the emission
// policy) together with the durable Entry DTOs inserted (one per clause
// binding). A duplicate coordinate returns nil, nil and inserts nothing.
func (j *Joiner) Apply(ev Event) ([]Result, []Entry) {
	coord := ev.Coord()
	if !j.markSeen(coord) {
		return nil, nil
	}

	bindings := j.topicBindings(ev.Topic)
	if len(bindings) == 0 {
		// Event for a topic that is not part of any join clause: the coordinate
		// is still recorded as seen so redelivery is suppressed.
		return nil, nil
	}

	var results []Result
	var entries []Entry

	for _, tb := range bindings {
		jk, ok := buildJoinKey(tb.clause.ID, ev.Data, tb.keys)
		if !ok {
			continue // join key absent/unset: cannot match this clause
		}

		bucket := j.shardFor(jk).get(jk)
		seq := j.nextSeq.Add(1) - 1
		rec := &record{
			seq:   seq,
			coord: coord,
			ts:    ev.Time,
			data:  cloneData(ev.Data), // own the payload even if the source map is pooled
		}

		// Probe the opposite side BEFORE inserting this record, so an event
		// never matches itself and each pair is emitted exactly once — when
		// the second record of the pair arrives.
		opposite := sideRight
		if tb.side == sideRight {
			opposite = sideLeft
		}
		for _, cp := range bucket.snapshot(opposite.String()) {
			if !withinWindow(j.plan.Window, ev.Time, cp.ts) {
				continue
			}
			res, ok := j.buildResult(tb.clause, ev, tb.side, rec, cp)
			if !ok {
				continue
			}
			results = append(results, res)
		}

		bucket.append(rec, tb.side)
		entries = append(entries, Entry{
			Seq:    seq,
			Clause: tb.clause.ID,
			Side:   tb.side.String(),
			JK:     jk,
			Coord:  coord,
			Time:   ev.Time,
			Data:   rec.data,
		})
	}

	return results, entries
}

// buildResult merges the pair, applies the emission requirement and assigns
// the deterministic result identity. `newRec` is the event currently being
// applied on newSide; `cp` is the previously stored counterpart.
func (j *Joiner) buildResult(c *Clause, ev Event, newSide side, newRec, cp *record) (Result, bool) {
	var left, right *record
	if newSide == sideLeft {
		left, right = newRec, cp
	} else {
		left, right = cp, newRec
	}

	merged := mergeData(left.data, right.data)
	if !meetsRequire(merged, j.plan.Require) {
		return Result{}, false
	}

	key := ""
	if j.plan.OutputKey != "" {
		if v, ok := merged[j.plan.OutputKey]; ok && v != nil {
			key = scalarString(v)
		}
	}
	if key == "" {
		key = joinKeyValue(c.ID, merged, c.LeftKeys)
	}

	return Result{
		ID:     resultID(c.ID, left.coord, right.coord),
		Topic:  j.plan.OutputTopic,
		Key:    key,
		Data:   merged,
		Clause: c.ID,
		Left:   left.coord,
		Right:  right.coord,
		At:     ev.Time,
	}, true
}

// Restore reinserts a persisted entry during WAL replay. It does not produce
// results: all results of a committed batch are reconstructed from the output
// ledger in the same frame.
func (j *Joiner) Restore(e Entry) {
	j.seenMu.Lock()
	j.seen[e.Coord] = struct{}{}
	j.seenMu.Unlock()

	if e.Seq >= j.nextSeq.Load() {
		j.nextSeq.Store(e.Seq + 1)
	}
	rec := &record{seq: e.Seq, coord: e.Coord, ts: e.Time, data: e.Data}
	bucket := j.shardFor(e.JK).get(e.JK)
	side := sideLeft
	if e.Side == "R" {
		side = sideRight
	}
	bucket.append(rec, side)
}

// withinWindow reports whether two event times are within the configured
// window. A zero window disables filtering; a zero timestamp on either side is
// treated as "unknown time" and does not exclude the pair.
func withinWindow(window time.Duration, a, b time.Time) bool {
	if window <= 0 {
		return true
	}
	if a.IsZero() || b.IsZero() {
		return true
	}
	d := a.Sub(b)
	if d < 0 {
		d = -d
	}
	return d <= window
}

func meetsRequire(data map[string]any, require []string) bool {
	for _, f := range require {
		v, ok := data[f]
		if !ok || v == nil {
			return false
		}
		if s, ok := v.(string); ok && s == "" {
			return false
		}
	}
	return true
}

// mergeData returns a fresh map containing left values then right values;
// right (the later/updating side for dimension enrichment) wins on collision.
func mergeData(left, right map[string]any) map[string]any {
	out := make(map[string]any, len(left)+len(right))
	for k, v := range left {
		out[k] = v
	}
	for k, v := range right {
		out[k] = v
	}
	return out
}

// cloneData shallow-copies the top-level map so the joiner owns its reference
// even when the caller reuses the source map (the Kafka decoder pools maps).
// Nested values decoded by encoding/json are freshly allocated per message and
// are retained safely.
func cloneData(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func scalarString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	default:
		return fmt.Sprint(v)
	}
}

func joinKeyValue(clauseID string, data map[string]any, keys []string) string {
	if len(keys) == 0 {
		return clauseID
	}
	k, ok := buildJoinKey(clauseID, data, keys)
	if !ok {
		return clauseID
	}
	return k
}

// Stats is a snapshot of joiner size counters for diagnostics/tests.
type Stats struct {
	SeenCoords   int
	Buckets      int
	LeftEntries  int
	RightEntries int
}

// Stats returns current counts.
func (j *Joiner) Stats() Stats {
	var st Stats
	j.seenMu.RLock()
	st.SeenCoords = len(j.seen)
	j.seenMu.RUnlock()
	for i := range j.shards {
		s := &j.shards[i]
		s.mu.RLock()
		st.Buckets += len(s.buckets)
		for _, b := range s.buckets {
			b.mu.RLock()
			st.LeftEntries += len(b.left)
			st.RightEntries += len(b.right)
			b.mu.RUnlock()
		}
		s.mu.RUnlock()
	}
	return st
}

// SortedSeenCoords returns the accepted coordinates in sorted order (tests).
func (j *Joiner) SortedSeenCoords() []string {
	j.seenMu.RLock()
	out := make([]string, 0, len(j.seen))
	for c := range j.seen {
		out = append(out, c.String())
	}
	j.seenMu.RUnlock()
	sort.Strings(out)
	return out
}
