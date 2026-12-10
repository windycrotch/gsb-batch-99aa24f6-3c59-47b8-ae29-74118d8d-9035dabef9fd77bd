// Package tier2_v3 — candidates.go
// Deterministic, concurrency-safe candidate selection for one probe window.
//
// A single probe may observe several XHR/Fetch responses that pass the Stage 1
// confidence threshold. The selection rule is fixed and is the ONLY way a
// terminal path obtains its answer:
//
//  1. Highest confidence wins.
//  2. On an exact confidence tie, the request that was observed first wins
//     (lowest arrival sequence assigned when the request is first seen, before
//     its response is fetched).
//
// The collector is the single source of truth for the probe's result. It is
// written by rod's hijack handler goroutines and read by the probe's terminal
// paths (window elapsed, early exit, navigation failure, context timeout).
// Because candidates live in a mutex-protected set instead of a bounded channel
// with a non-blocking send, a candidate can never be dropped by a full buffer,
// and every terminal path snapshots the same canonical selection.
//
// Window freeze semantics
// -----------------------
//   - While the window is open every observed request gets an arrival sequence.
//   - The first offered candidate at/above earlyExitConfidence locks the set:
//     the early signal fires once and requests observed after the lock cannot
//     change the answer. Requests that were already observed (lower sequence)
//     but are still scoring may still be recorded; they can only win by the
//     documented rule, and the triggering candidate is always retained.
//   - At window end / navigation failure the collector stops admitting new
//     arrivals and gives already-observed scoring requests a bounded settle
//     window before the final snapshot.
//   - The timeout path snapshots immediately; candidates already recorded are
//     still returned.
//   - freeze() is called on every terminal path; afterwards no offer is accepted.
package tier2_v3

import (
	"sync"
	"sync/atomic"
	"time"
)

type collectorState int

const (
	// stateOpen accepts new arrivals and offers.
	stateOpen collectorState = iota
	// stateEarlyLocked: an early-exit threshold candidate has been selected;
	// only requests observed before the trigger may still contribute.
	stateEarlyLocked
	// stateDraining: the window ended normally or via navigation failure;
	// new arrivals are rejected, in-flight requests may still offer.
	stateDraining
	// stateFrozen: the final snapshot has been taken; everything is ignored.
	stateFrozen
)

// candidateCollector accumulates scored candidates for one probe.
type candidateCollector struct {
	mu           sync.Mutex
	state        collectorState
	best         *NetworkHit
	triggerAtSeq int64

	// arrivalSeq is incremented atomically in begin(); it defines arrival order.
	arrivalSeq int64

	// inflight tracks sequences of requests that have been observed and are
	// still loading/scoring their response.
	inflight map[int64]struct{}

	// early is closed exactly once when the first threshold candidate arrives.
	early     chan struct{}
	earlyOnce sync.Once

	// drained is signalled (best-effort, buffered) whenever inflight drops to 0.
	drained chan struct{}

	threshold float64
}

func newCandidateCollector(earlyThreshold float64) *candidateCollector {
	return &candidateCollector{
		state:     stateOpen,
		inflight:  make(map[int64]struct{}),
		early:     make(chan struct{}),
		drained:   make(chan struct{}, 1),
		threshold: earlyThreshold,
	}
}

// early returns the channel closed when the early-exit threshold is reached.
func (c *candidateCollector) earlyChan() <-chan struct{} { return c.early }

// begin reserves an arrival slot for a request that passed the cheap filters
// and is about to load its response. The returned sequence is the request's
// arrival order. ok is false once the probe has stopped accepting new
// arrivals; the handler must then continue the request without scoring.
func (c *candidateCollector) begin() (seq int64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != stateOpen {
		return 0, false
	}
	seq = atomic.AddInt64(&c.arrivalSeq, 1)
	c.inflight[seq] = struct{}{}
	return seq, true
}

// end marks a reserved request as finished scoring (candidate or not).
func (c *candidateCollector) end(seq int64) {
	c.mu.Lock()
	delete(c.inflight, seq)
	empty := len(c.inflight) == 0
	c.mu.Unlock()
	if empty {
		select {
		case c.drained <- struct{}{}:
		default:
		}
	}
}

// offer records a scored candidate and applies the canonical selection rule.
// The first candidate reaching the early threshold locks the probe result and
// signals the early channel exactly once.
func (c *candidateCollector) offer(hit *NetworkHit) {
	if hit == nil {
		return
	}

	triggered := false
	c.mu.Lock()
	switch c.state {
	case stateFrozen:
		c.mu.Unlock()
		return

	case stateOpen:
		if c.best == nil || betterCandidate(hit, c.best) {
			c.best = hit
		}
		if hit.Confidence >= c.threshold {
			c.state = stateEarlyLocked
			c.triggerAtSeq = hit.Seq
			triggered = true
		}

	case stateEarlyLocked:
		// A request observed before the trigger may still finish and win under
		// the same rule; anything observed at/after the trigger is a later
		// request and must not change the locked result.
		if hit.Seq < c.triggerAtSeq && (c.best == nil || betterCandidate(hit, c.best)) {
			c.best = hit
		}

	case stateDraining:
		if c.best == nil || betterCandidate(hit, c.best) {
			c.best = hit
		}
	}
	c.mu.Unlock()

	if triggered {
		c.earlyOnce.Do(func() { close(c.early) })
	}
}

// triggerSeq reports the sequence of the candidate that triggered early exit.
func (c *candidateCollector) triggerSeq() (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.triggerAtSeq, c.state == stateEarlyLocked
}

// markDraining closes the window to new arrivals. Requests already reserved
// keep scoring and may still be recorded.
func (c *candidateCollector) markDraining() {
	c.mu.Lock()
	if c.state == stateOpen {
		c.state = stateDraining
	}
	c.mu.Unlock()
}

// freeze finalizes the collector; the next snapshot is the definitive answer.
func (c *candidateCollector) freeze() {
	c.mu.Lock()
	c.state = stateFrozen
	c.mu.Unlock()
}

// snapshot returns a defensive copy of the current best candidate, or nil.
func (c *candidateCollector) snapshot() *NetworkHit {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.best == nil {
		return nil
	}
	cp := *c.best
	return &cp
}

// inflightCount returns how many reserved requests are still scoring.
func (c *candidateCollector) inflightCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.inflight)
}

// waitInflight blocks until all reserved requests have finished or d elapses.
func (c *candidateCollector) waitInflight(d time.Duration) {
	if c.inflightCount() == 0 {
		return
	}
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	for c.inflightCount() > 0 {
		select {
		case <-c.drained:
		case <-deadline.C:
			return
		}
	}
}

// waitForOlder blocks until no request with sequence lower than seq is still
// scoring, or d elapses. Used after early exit so already-arrived requests get
// a bounded chance to finish; a hung response can never hold the probe open.
func (c *candidateCollector) waitForOlder(seq int64, d time.Duration) {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		anyOlder := false
		for s := range c.inflight {
			if s < seq {
				anyOlder = true
				break
			}
		}
		c.mu.Unlock()
		if !anyOlder {
			return
		}
		select {
		case <-c.drained:
		case <-deadline.C:
			return
		}
	}
}

// betterCandidate reports whether a should replace b under the fixed rule:
// higher confidence wins; an exact tie goes to the lower arrival sequence.
func betterCandidate(a, b *NetworkHit) bool {
	if a.Confidence != b.Confidence {
		return a.Confidence > b.Confidence
	}
	return a.Seq < b.Seq
}

// SelectBest applies the probe selection rule to an explicit candidate list.
// It is exported so the rule can be unit-tested and reused without a browser.
// The input order does not matter: the winner is deterministic across
// permutations (highest confidence, then earliest arrival sequence).
func SelectBest(hits []*NetworkHit) *NetworkHit {
	var best *NetworkHit
	for _, h := range hits {
		if h == nil {
			continue
		}
		if best == nil || betterCandidate(h, best) {
			best = h
		}
	}
	if best == nil {
		return nil
	}
	cp := *best
	return &cp
}
