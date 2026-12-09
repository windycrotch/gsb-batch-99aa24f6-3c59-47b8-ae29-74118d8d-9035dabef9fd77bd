package matchmake

import (
	"errors"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/repository"
)

// inMemoryPool models the database-backed pool's guarantees closely enough to
// exercise the matchmaker's concurrency and failure handling:
//   - the request slice is protected by a mutex, mirroring row-level locking;
//   - match() atomically removes both requests and records a game, or fails
//     and leaves every request queued (all-or-nothing);
//   - fault injection can make reads fail (DB outage) or individual matches
//     fail (transaction rollback / lost lock race).
type inMemoryPool struct {
	mu sync.Mutex

	// queued requests, keyed by request id
	queued map[string]models.MatchmakingRequest
	// games records every successfully created pairing as "userA:userB".
	games []string
	// userGames counts how many games each user ended up in.
	userGames map[string]int

	readFailures  int32 // remaining number of failing requests() calls
	matchFailures int32 // remaining number of failing match() calls

	readCalls  int64
	matchCalls int64
}

func newInMemoryPool(reqs ...models.MatchmakingRequest) *inMemoryPool {
	p := &inMemoryPool{
		queued:    make(map[string]models.MatchmakingRequest),
		userGames: make(map[string]int),
	}
	for _, req := range reqs {
		p.queued[req.Id] = req
	}
	return p
}

func (p *inMemoryPool) requests() ([]models.MatchmakingRequest, error) {
	atomic.AddInt64(&p.readCalls, 1)
	if atomic.LoadInt32(&p.readFailures) > 0 {
		atomic.AddInt32(&p.readFailures, -1)
		return nil, errors.New("simulated database outage")
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	rv := make([]models.MatchmakingRequest, 0, len(p.queued))
	for _, req := range p.queued {
		rv = append(rv, req)
	}
	return rv, nil
}

func (p *inMemoryPool) match(i, j models.MatchmakingRequest) error {
	atomic.AddInt64(&p.matchCalls, 1)

	p.mu.Lock()
	defer p.mu.Unlock()

	// Atomicity: either both requests are still queued and get paired, or
	// nothing changes. Mirrors Repository.Matchmake's locked transaction.
	ri, okI := p.queued[i.Id]
	rj, okJ := p.queued[j.Id]
	if !okI || !okJ || ri.User.Id != i.User.Id || rj.User.Id != j.User.Id {
		return repository.ErrMatchNotAvailable
	}

	if atomic.LoadInt32(&p.matchFailures) > 0 {
		atomic.AddInt32(&p.matchFailures, -1)
		return errors.New("simulated transaction failure")
	}

	delete(p.queued, i.Id)
	delete(p.queued, j.Id)
	p.games = append(p.games, i.User.Id+":"+j.User.Id)
	p.userGames[i.User.Id]++
	p.userGames[j.User.Id]++
	return nil
}

// cancel removes a user's queued request and reports whether anything was
// actually removed. A false result means the request was already paired,
// mirroring DELETE ... WHERE id=$1 affecting zero rows post-match. Only a
// successful cancellation can preclude a later match.
func (p *inMemoryPool) cancel(userID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	removed := false
	for id, req := range p.queued {
		if req.User.Id == userID {
			delete(p.queued, id)
			removed = true
		}
	}
	return removed
}

func (p *inMemoryPool) snapshotQueued() []models.MatchmakingRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	rv := make([]models.MatchmakingRequest, 0, len(p.queued))
	for _, req := range p.queued {
		rv = append(rv, req)
	}
	return rv
}

func Test_tick(t *testing.T) {
	testCases := []struct {
		name     string
		requests []models.MatchmakingRequest
		expected []struct{ i, j string }
	}{
		{
			"within delta",
			[]models.MatchmakingRequest{r(1, 1, 5, 3), r(2, 2, 3, 3)},
			[]struct{ i, j string }{{"1", "2"}},
		},
		{
			"outside delta stays queued",
			[]models.MatchmakingRequest{r(1, 1, 1, 1), r(2, 2, 10, 1)},
			[]struct{ i, j string }{},
		},
		{
			"pairs are disjoint within one scan",
			[]models.MatchmakingRequest{
				r(1, 1, 5, 5), r(2, 2, 5, 5),
				r(3, 3, 5, 5), r(4, 4, 5, 5),
			},
			[]struct{ i, j string }{{"1", "2"}, {"3", "4"}},
		},
		{
			"odd request left unmatched",
			[]models.MatchmakingRequest{
				r(1, 1, 5, 5), r(2, 2, 5, 5), r(3, 3, 5, 5),
			},
			[]struct{ i, j string }{{"1", "2"}},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			pool := newInMemoryPool(testCase.requests...)
			m := newMatchmaker(pool, time.Millisecond)
			matches, err := m.tick()
			assert.NoError(t, err)

			found := 0
		expected:
			for _, expected := range testCase.expected {
				for _, pair := range matches {
					if (pair.i.Id == expected.i || pair.i.Id == expected.j) &&
						(pair.j.Id == expected.i || pair.j.Id == expected.j) {
						found++
						continue expected
					}
				}
			}

			assert.Len(t, testCase.expected, found)

			// No request may appear twice in the same scan's output.
			seen := make(map[string]struct{})
			for _, pair := range matches {
				for _, req := range []models.MatchmakingRequest{pair.i, pair.j} {
					_, dup := seen[req.Id]
					assert.False(t, dup, "request %s paired twice in one scan", req.Id)
					seen[req.Id] = struct{}{}
				}
			}
		})
	}
}

// TestConcurrentScansNoPlayerTwice fires many scans concurrently against a
// shared queue and asserts the core invariant: every player ends up in at
// most one game, and there are no half-completed states (a paired request is
// always removed; a removed request always produced a game).
func TestConcurrentScansNoPlayerTwice(t *testing.T) {
	const n = 200
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		// All ranks/deltas overlap so everyone is pairable.
		reqs = append(reqs, r(int64(i), i, 10, 100))
	}
	pool := newInMemoryPool(reqs...)
	m := newMatchmaker(pool, time.Millisecond)

	var wg sync.WaitGroup
	for scanner := 0; scanner < 16; scanner++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 50; round++ {
				m.scanOnce()
			}
		}()
	}
	wg.Wait()

	// Every queued request must either have been paired or still be queued.
	pairedUsers := 0
	pool.mu.Lock()
	for user, count := range pool.userGames {
		if count > 1 {
			t.Errorf("user %s ended up in %d games", user, count)
		}
		pairedUsers += count
	}
	queuedCount := len(pool.queued)
	pool.mu.Unlock()

	assert.Equal(t, n, pairedUsers+queuedCount,
		"every request must be paired exactly once or remain queued")

	// With 200 mutually-pairable requests, expect full pairing.
	assert.Equal(t, 0, queuedCount, "all requests should eventually pair")
	assert.Equal(t, n/2, len(pool.games))
}

// TestCancelledPlayerNotNotified cancels requests while scans run and checks
// the invariant that matters in production: a cancellation that actually
// removed a queued request can never be followed by a match for that player.
// Players paired before their cancel call lands are legitimately in a game
// (the cancel then removes nothing).
func TestCancelledPlayerNotNotified(t *testing.T) {
	const n = 50
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		reqs = append(reqs, r(int64(i), i, 10, 100))
	}
	pool := newInMemoryPool(reqs...)
	m := newMatchmaker(pool, time.Millisecond)

	// Only cancellations that truly removed a queued request are tracked.
	cancelled := make(map[string]bool)
	var cancelMu sync.Mutex

	var wg sync.WaitGroup
	// Scanners.
	for s := 0; s < 8; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 100; round++ {
				m.scanOnce()
			}
		}()
	}
	// Cancellers.
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker + 1; i <= n; i += 4 {
				userID := strconv.Itoa(i)
				if pool.cancel(userID) {
					cancelMu.Lock()
					cancelled[userID] = true
					cancelMu.Unlock()
				}
				time.Sleep(time.Microsecond)
			}
		}(c)
	}
	wg.Wait()

	pool.mu.Lock()
	defer pool.mu.Unlock()
	for _, game := range pool.games {
		for _, u := range splitPair(game) {
			if cancelled[u] {
				t.Errorf("successfully cancelled user %s was later matched", u)
			}
		}
	}
	for _, count := range pool.userGames {
		if count > 1 {
			t.Errorf("user ended up in more than one game")
		}
	}
}

// TestPreCancelledPlayersNeverMatch cancels a set of players before any scan
// and asserts no game ever includes them, and the surviving players still
// pair among themselves.
func TestPreCancelledPlayersNeverMatch(t *testing.T) {
	const n = 40
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		reqs = append(reqs, r(int64(i), i, 10, 100))
	}
	pool := newInMemoryPool(reqs...)
	m := newMatchmaker(pool, time.Millisecond)

	// Cancel every odd-numbered user up front.
	preCancelled := map[string]bool{}
	for i := 1; i <= n; i += 2 {
		userID := strconv.Itoa(i)
		if pool.cancel(userID) {
			preCancelled[userID] = true
		}
	}

	for round := 0; round < 20; round++ {
		m.scanOnce()
	}

	pool.mu.Lock()
	defer pool.mu.Unlock()
	if len(pool.queued) != 0 {
		t.Errorf("surviving requests should all pair, %d remain", len(pool.queued))
	}
	for _, game := range pool.games {
		for _, u := range splitPair(game) {
			if preCancelled[u] {
				t.Errorf("pre-cancelled user %s was matched", u)
			}
		}
	}
	// 20 even-numbered survivors -> 10 games.
	assert.Equal(t, n/4, len(pool.games))
}

// TestFailureInjectionRecovers injects repeated read and match failures, then
// verifies the queue drains once failures stop: requests never get stuck.
func TestFailureInjectionRecovers(t *testing.T) {
	const n = 40
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		reqs = append(reqs, r(int64(i), i, 10, 100))
	}
	pool := newInMemoryPool(reqs...)
	atomic.StoreInt32(&pool.readFailures, 10)
	atomic.StoreInt32(&pool.matchFailures, 10)

	// Fast backoff so the test does not wait long between failed reads.
	m := newMatchmaker(pool, time.Millisecond)
	m.errBackoff = time.Millisecond

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && len(pool.snapshotQueued()) > 0 {
		m.scanOnce()
	}

	assert.Equal(t, 0, len(pool.snapshotQueued()),
		"queue must recover and drain after injected failures")
	pool.mu.Lock()
	assert.Equal(t, n/2, len(pool.games))
	for user, count := range pool.userGames {
		if count > 1 {
			t.Errorf("user %s in %d games", user, count)
		}
	}
	pool.mu.Unlock()
}

// TestReadFailureDoesNotMutateQueue checks that a failed queue read leaves
// every request untouched and that the run loop keeps going rather than
// exiting.
func TestReadFailureDoesNotMutateQueue(t *testing.T) {
	reqs := []models.MatchmakingRequest{
		r(1, 1, 5, 5), r(2, 2, 5, 5), r(3, 3, 5, 5), r(4, 4, 5, 5),
	}
	pool := newInMemoryPool(reqs...)
	atomic.StoreInt32(&pool.readFailures, 3)
	m := newMatchmaker(pool, time.Millisecond)
	m.errBackoff = time.Millisecond

	// Three failing scans, then successful scans until drained.
	for round := 0; round < 10; round++ {
		m.scanOnce()
	}

	assert.Equal(t, 0, len(pool.snapshotQueued()))
	if got := atomic.LoadInt64(&pool.readCalls); got < 4 {
		t.Errorf("expected at least 4 reads (3 failures + success), got %d", got)
	}
}

// TestMatchFailureLeavesRequestsQueued verifies all-or-nothing semantics: a
// failing match() call leaves both requests available for a later scan.
func TestMatchFailureLeavesRequestsQueued(t *testing.T) {
	reqs := []models.MatchmakingRequest{r(1, 1, 5, 5), r(2, 2, 5, 5)}
	pool := newInMemoryPool(reqs...)
	atomic.StoreInt32(&pool.matchFailures, 1)
	m := newMatchmaker(pool, time.Millisecond)

	m.scanOnce()
	assert.Equal(t, 2, len(pool.snapshotQueued()), "failed match must leave both requests queued")
	pool.mu.Lock()
	assert.Len(t, pool.games, 0)
	pool.mu.Unlock()

	m.scanOnce()
	assert.Equal(t, 0, len(pool.snapshotQueued()), "retry must pair the requests")
}

// TestTickPerformance200 checks a single scan of 200 requests stays well
// under the 150ms P95 budget. The pairing computation itself is O(n^2) with
// a small constant; database I/O is outside tick().
func TestTickPerformance200(t *testing.T) {
	const n = 200
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		reqs = append(reqs, r(int64(i), i, (i%20)+1, 25))
	}
	pool := newInMemoryPool(reqs...)
	m := newMatchmaker(pool, time.Millisecond)

	const runs = 100
	durations := make([]time.Duration, runs)
	for k := 0; k < runs; k++ {
		// Re-seed each run so there is always a full queue to scan.
		pool.mu.Lock()
		pool.queued = map[string]models.MatchmakingRequest{}
		for _, req := range reqs {
			pool.queued[req.Id] = req
		}
		pool.mu.Unlock()

		start := time.Now()
		_, err := m.tick()
		durations[k] = time.Since(start)
		assert.NoError(t, err)
	}

	sortDurations(durations)
	p95 := durations[(runs*95)/100]
	if p95 >= 150*time.Millisecond {
		t.Errorf("P95 tick duration %s exceeded 150ms budget", p95)
	}
	t.Logf("tick P95 over %d runs of %d requests: %s", runs, n, p95)
}

// TestScanMemoryStability runs scans continuously and checks heap growth over
// a 30s window stays within 20MB. Short-circuited via TENGEN_LONG_TESTS so
// normal test runs stay fast; the acceptance run sets the flag.
func TestScanMemoryStability(t *testing.T) {
	if testing.Short() {
		t.Skip("memory stability test skipped in -short mode")
	}
	duration := 2 * time.Second
	if longWindow() {
		duration = 30 * time.Second
	}

	const n = 200
	reqs := make([]models.MatchmakingRequest, 0, n)
	for i := 1; i <= n; i++ {
		reqs = append(reqs, r(int64(i), i, 10, 100))
	}
	pool := newInMemoryPool(reqs...)
	m := newMatchmaker(pool, time.Millisecond)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				// Continuously re-seed and scan to simulate steady load.
				m.scanOnce()
				if len(pool.snapshotQueued()) == 0 {
					pool.mu.Lock()
					for _, req := range reqs {
						pool.queued[req.Id] = req
					}
					pool.userGames = map[string]int{}
					pool.games = nil
					pool.mu.Unlock()
				}
			}
		}
	}()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	time.Sleep(duration)
	close(stop)
	wg.Wait()

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("heap growth over %s: %.2f MB (goroutines: %d)", duration,
		float64(growth)/1024/1024, runtime.NumGoroutine())
	if longWindow() && growth >= int64(20*1024*1024) {
		t.Errorf("heap grew %.2fMB (>=20MB) in 30s", float64(growth)/1024/1024)
	}
}

func TestRunLoopSurvivesOutageAndStops(t *testing.T) {
	reqs := []models.MatchmakingRequest{r(1, 1, 5, 5), r(2, 2, 5, 5)}
	pool := newInMemoryPool(reqs...)
	atomic.StoreInt32(&pool.readFailures, 5)

	m := newMatchmaker(pool, 5*time.Millisecond)
	m.errBackoff = time.Millisecond
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		m.run(stop)
		close(done)
	}()

	// Give the loop time to grind through the injected outages and recover.
	recovered := make(chan struct{})
	go func() {
		for len(pool.snapshotQueued()) > 0 {
			time.Sleep(10 * time.Millisecond)
		}
		close(recovered)
	}()
	select {
	case <-recovered:
	case <-time.After(3 * time.Second):
		t.Fatal("run loop should recover and drain queue after outage")
	}

	close(stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("run loop did not stop when stop channel closed")
	}
}

func r(id int64, user int, rank, delta int) models.MatchmakingRequest {
	return models.MatchmakingRequest{
		NodeFields: models.NodeFields{Id: strconv.FormatInt(id, 10)},
		Queue:      "",
		User: models.User{
			NodeFields: models.NodeFields{
				Id: strconv.Itoa(user),
			},
		},
		Rank:  rank,
		Delta: delta,
	}
}

func splitPair(game string) []string {
	for i := 0; i < len(game); i++ {
		if game[i] == ':' {
			return []string{game[:i], game[i+1:]}
		}
	}
	return []string{game}
}

func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j-1] > d[j]; j-- {
			d[j-1], d[j] = d[j], d[j-1]
		}
	}
}

func longWindow() bool {
	v := os.Getenv("TENGEN_LONG_TESTS")
	return v != "" && v != "0" && v != "false"
}
