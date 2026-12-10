package tier2_v3

// CFix regression tests for the deterministic candidate selection and the
// per-probe collector lifecycle. These are pure in-process tests (no browser)
// and exercise the exact semantics required by the fix:
//   - highest confidence wins
//   - exact ties go to the earliest arrival sequence
//   - the early threshold locks the result against later arrivals
//   - every terminal path observes the same frozen snapshot

import (
	"sync"
	"testing"
	"time"
)

func cfixHit(seq int64, conf float64, url string) *NetworkHit {
	return &NetworkHit{URL: url, Method: "GET", Confidence: conf, Seq: seq}
}

func TestCFixSelectBest_HighestConfidence(t *testing.T) {
	got := SelectBest([]*NetworkHit{cfixHit(1, 0.64, "a"), cfixHit(2, 0.92, "b"), cfixHit(3, 0.75, "c")})
	if got == nil || got.Seq != 2 || got.Confidence != 0.92 {
		t.Fatalf("unexpected winner: %+v", got)
	}
}

func TestCFixSelectBest_TieEarliestArrival(t *testing.T) {
	// Input order is deliberately shuffled relative to sequence.
	got := SelectBest([]*NetworkHit{cfixHit(3, 0.90, "c"), cfixHit(1, 0.90, "a"), cfixHit(2, 0.90, "b")})
	if got == nil || got.Seq != 1 || got.URL != "a" {
		t.Fatalf("tie should break to earliest seq=1, got %+v", got)
	}
}

func TestCFixSelectBest_PermutationDeterminism(t *testing.T) {
	base := []*NetworkHit{
		cfixHit(1, 0.61, "1"), cfixHit(2, 0.90, "2"), cfixHit(3, 0.90, "3"),
		cfixHit(4, 0.71, "4"), cfixHit(5, 0.90, "5"),
	}
	for iter := 0; iter < 200; iter++ {
		perm := append([]*NetworkHit(nil), base...)
		// Deterministic pseudo-shuffle without math/rand seed concerns.
		for i := len(perm) - 1; i > 0; i-- {
			j := (iter*31 + i*17) % (i + 1)
			perm[i], perm[j] = perm[j], perm[i]
		}
		got := SelectBest(perm)
		if got == nil || got.Seq != 2 {
			t.Fatalf("iter %d: expected stable tie winner seq=2, got %+v", iter, got)
		}
	}
}

func TestCFixSelectBest_NilAndEmpty(t *testing.T) {
	if SelectBest(nil) != nil {
		t.Fatal("nil input must yield nil")
	}
	if SelectBest([]*NetworkHit{nil, nil}) != nil {
		t.Fatal("nil-only input must yield nil")
	}
}

func TestCFixCollector_SelectsBestAcrossArrivals(t *testing.T) {
	// All scores stay below the early-exit threshold so every arrival is admitted.
	c := newCandidateCollector(earlyExitConfidence)
	seqs := []int64{}
	for _, h := range []*NetworkHit{cfixHit(0, 0.61, "a"), cfixHit(0, 0.73, "b"), cfixHit(0, 0.70, "c")} {
		seq, ok := c.begin()
		if !ok {
			t.Fatal("collector refused an arrival while open")
		}
		seqs = append(seqs, seq)
		h.Seq = seq
		c.offer(h)
		c.end(seq)
	}
	c.freeze()
	snap := c.snapshot()
	if snap == nil || snap.URL != "b" || snap.Confidence != 0.73 || snap.Seq != seqs[1] {
		t.Fatalf("unexpected snapshot %+v (seqs=%v)", snap, seqs)
	}
}

func TestCFixCollector_TieUsesArrivalOrder(t *testing.T) {
	c := newCandidateCollector(earlyExitConfidence)
	// Offer equal-confidence candidates; the first observed (lowest seq) wins.
	for _, conf := range []float64{0.70, 0.70, 0.70} {
		seq, _ := c.begin()
		c.offer(cfixHit(seq, conf, "u"))
		c.end(seq)
	}
	c.freeze()
	if got := c.snapshot(); got == nil || got.Seq != 1 {
		t.Fatalf("expected earliest seq=1 on tie, got %+v", got)
	}
}

func TestCFixCollector_EarlyLockIgnoresLaterArrivals(t *testing.T) {
	c := newCandidateCollector(0.85)

	// seq 1: moderate candidate.
	s1, _ := c.begin()
	c.offer(cfixHit(s1, 0.60, "earlier-moderate"))
	c.end(s1)

	// seq 2: threshold candidate triggers early exit.
	s2, _ := c.begin()
	c.offer(cfixHit(s2, 0.85, "trigger"))
	c.end(s2)

	select {
	case <-c.earlyChan():
	case <-time.After(time.Second):
		t.Fatal("early channel was not signalled")
	}
	if seq, ok := c.triggerSeq(); !ok || seq != s2 {
		t.Fatalf("trigger seq=%d ok=%v, want %d true", seq, ok, s2)
	}

	// A request observed AFTER the lock must be rejected at begin().
	if _, ok := c.begin(); ok {
		t.Fatal("begin must reject new arrivals after early lock")
	}

	// A later-offering candidate (simulating a slow response from a request
	// observed after the trigger) must not change the frozen answer.
	c.offer(cfixHit(999, 0.99, "late-high"))

	c.freeze()
	got := c.snapshot()
	if got == nil || got.URL != "trigger" || got.Confidence != 0.85 {
		t.Fatalf("early result must stay the trigger candidate, got %+v", got)
	}
}

func TestCFixCollector_PreTriggerInflightCanStillWin(t *testing.T) {
	c := newCandidateCollector(0.85)

	// seq 1 observed first but its response is slow; reserve it as inflight.
	s1, _ := c.begin()

	// seq 2 reaches the threshold first and triggers.
	s2, _ := c.begin()
	c.offer(cfixHit(s2, 0.86, "trigger"))

	// The older request (seq 1) finishes scoring afterwards with a higher
	// confidence; per the arrival-order rule it may still become the answer.
	c.offer(cfixHit(s1, 0.95, "older-best"))
	c.end(s1)
	c.end(s2)

	c.freeze()
	got := c.snapshot()
	if got == nil || got.Seq != s1 || got.Confidence != 0.95 {
		t.Fatalf("older pre-trigger candidate should win by the global rule, got %+v", got)
	}
}

func TestCFixCollector_WindowDrainRejectsNewAndAcceptsInflight(t *testing.T) {
	c := newCandidateCollector(0.85)
	s1, _ := c.begin()
	c.markDraining()

	if _, ok := c.begin(); ok {
		t.Fatal("begin after markDraining must be rejected")
	}
	c.offer(cfixHit(s1, 0.77, "boundary"))
	c.end(s1)
	c.waitInflight(time.Second)
	c.freeze()
	if got := c.snapshot(); got == nil || got.URL != "boundary" {
		t.Fatalf("in-flight boundary candidate must be retained, got %+v", got)
	}

	// After freeze nothing is accepted.
	c.offer(cfixHit(123, 0.99, "after-freeze"))
	if got := c.snapshot(); got != nil && got.URL == "after-freeze" {
		t.Fatal("offer after freeze must be ignored")
	}
}

func TestCFixCollector_ConcurrentOffersAreConsistent(t *testing.T) {
	c := newCandidateCollector(1.01) // never triggers early in this test
	const goroutines = 16
	const perG = 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				seq, ok := c.begin()
				if !ok {
					return
				}
				// Confidence derived from sequence; the max must be deterministic.
				conf := 0.1 + float64(seq%100)/1000.0
				c.offer(cfixHit(seq, conf, "u"))
				c.end(seq)
			}
		}(g)
	}
	wg.Wait()
	c.freeze()
	got := c.snapshot()
	if got == nil {
		t.Fatal("expected a winner")
	}
	// Highest possible confidence from seq%100==99 -> 0.199; tie among many
	// such seqs must resolve to the lowest seq.
	if got.Confidence < 0.198 || got.Seq != 99 {
		t.Fatalf("unexpected concurrent winner conf=%v seq=%d", got.Confidence, got.Seq)
	}
}

func TestCFixPickBest_ChannelTieFIFO(t *testing.T) {
	ch := make(chan *NetworkHit, 4)
	ch <- cfixHit(1, 0.9, "first")
	ch <- cfixHit(2, 0.9, "second")
	ch <- cfixHit(3, 0.95, "best")
	got := pickBest(ch)
	if got == nil || got.URL != "best" {
		t.Fatalf("pickBest returned %+v", got)
	}

	tie := make(chan *NetworkHit, 2)
	tie <- cfixHit(1, 0.9, "first")
	tie <- cfixHit(2, 0.9, "second")
	if got := pickBest(tie); got == nil || got.URL != "first" {
		t.Fatalf("channel tie must keep FIFO first, got %+v", got)
	}
	if got := pickBest(make(chan *NetworkHit)); got != nil {
		t.Fatal("empty channel must yield nil")
	}
}
