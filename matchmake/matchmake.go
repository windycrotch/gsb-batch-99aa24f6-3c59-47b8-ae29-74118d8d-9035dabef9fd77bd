package matchmake

import (
	"log"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/tengen-io/server/db"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"github.com/tengen-io/server/repository"
)

// pool abstracts the matchmaking queue so the scanner can be exercised
// against in-memory fakes in tests.
type pool interface {
	requests() ([]models.MatchmakingRequest, error)
	// match pairs two requests atomically. It returns
	// repository.ErrMatchNotAvailable when one side was cancelled or already
	// matched by a concurrent scan; the remaining request simply waits for
	// the next tick.
	match(models.MatchmakingRequest, models.MatchmakingRequest) error
}

type DbPool struct {
	repo *repository.Repository
}

func (p DbPool) requests() ([]models.MatchmakingRequest, error) {
	return p.repo.GetMatchmakingRequests()
}

func (p DbPool) match(i models.MatchmakingRequest, j models.MatchmakingRequest) error {
	game, err := p.repo.Matchmake(i, j)
	if err != nil {
		if err == repository.ErrMatchNotAvailable || repository.IsLockNotAvailable(err) {
			// Benign race: cancellation, duplicate delivery, or another
			// scanner got there first. Nothing to roll back — the database
			// transaction already did.
			log.Printf("matchmake: pair (%s,%s) skipped: %s", i.User.Id, j.User.Id, err)
			return err
		}
		log.Printf("matchmake: pair (%s,%s) failed, requests stay queued: %s", i.User.Id, j.User.Id, err)
		return err
	}

	log.Printf("matched users %s and %s into game %s", i.User.Id, j.User.Id, game.Id)
	return nil
}

type match struct {
	i models.MatchmakingRequest
	j models.MatchmakingRequest
}

type matchmaker struct {
	pool pool

	// scanMu serializes scans within this process. Cross-process and
	// cross-goroutine safety is ultimately enforced by row locks in
	// Repository.Matchmake; this mutex additionally avoids wasting database
	// work on overlapping scans of the same snapshot.
	scanMu sync.Mutex

	tickInterval time.Duration

	// backoff for a scan whose queue read fails (e.g. database outage).
	// Successful scans reset it.
	errBackoff time.Duration
}

const (
	initialErrBackoff = 100 * time.Millisecond
	maxErrBackoff     = 10 * time.Second
)

func newMatchmaker(pool pool, tick time.Duration) *matchmaker {
	return &matchmaker{
		pool:         pool,
		tickInterval: tick,
		errBackoff:   initialErrBackoff,
	}
}

// run drives periodic scans until stop is closed. A failure to read the
// queue never exits the loop: it backs off and retries, so a database
// outage pauses progress temporarily and resumes automatically once the
// database is reachable again.
func (m *matchmaker) run(stop <-chan struct{}) {
	for {
		m.scanOnce()

		select {
		case <-stop:
			log.Println("matchmaker: stopping")
			return
		case <-time.After(m.tickInterval):
		}
	}
}

// scanOnce performs a single scan-and-pair cycle and is safe to invoke
// concurrently; overlapping callers are serialized.
func (m *matchmaker) scanOnce() {
	m.scanMu.Lock()
	defer m.scanMu.Unlock()

	log.Println("starting matchmaking run...")
	start := time.Now()

	matches, err := m.tick()
	if err != nil {
		// The queue itself could not be read. Do NOT spin: wait with capped
		// exponential backoff, then try again. Every queued request stays
		// untouched and will be picked up once reads succeed.
		log.Printf("error in matchmaking run: %s (backing off %s)", err, m.errBackoff)
		select {
		case <-time.After(m.errBackoff):
		}
		m.errBackoff *= 2
		if m.errBackoff > maxErrBackoff {
			m.errBackoff = maxErrBackoff
		}
		return
	}
	m.errBackoff = initialErrBackoff

	var succeeded, skipped int
	for _, pair := range matches {
		if err := m.pool.match(pair.i, pair.j); err != nil {
			// A failed pairing leaves both requests queued by construction;
			// the next scan retries. Count it but keep processing the rest
			// of this scan so one bad pair does not stall the queue.
			skipped++
			continue
		}
		succeeded++
	}

	log.Printf("matchmaking done. succeeded: %d, skipped: %d, elapsed: %dms",
		succeeded, skipped, time.Since(start)/time.Millisecond)
}

// tick reads the queue and computes a set of pairwise-disjoint candidate
// matches. Each request appears in at most one candidate pair, so a single
// scan can never double-pair a player. Commit-time row locking then makes
// the guarantee hold across concurrent scans and duplicate deliveries.
func (m *matchmaker) tick() ([]match, error) {
	requests, err := m.pool.requests()
	if err != nil {
		return nil, err
	}

	// Deterministic ordering makes pairing stable and testable, and ensures
	// the oldest (lowest id) requests get first pick of partners.
	sort.Slice(requests, func(a, b int) bool {
		return requests[a].Id < requests[b].Id
	})

	n := len(requests)
	consumed := make([]bool, n)
	// Defensive: the schema's UNIQUE(user_id) constraint means one queued
	// request per user, but track user ids explicitly so duplicate rows can
	// never produce two games for the same player even if that changes.
	consumedUsers := make(map[string]struct{}, n)
	matches := make([]match, 0, n/2)

	for i := 0; i < n; i++ {
		if consumed[i] {
			continue
		}
		r1 := requests[i]
		if _, dup := consumedUsers[r1.User.Id]; dup {
			consumed[i] = true
			continue
		}

		bestIdx := -1
		bestDelta := 0
		for j := 0; j < n; j++ {
			if i == j || consumed[j] {
				continue
			}
			r2 := requests[j]
			if _, dup := consumedUsers[r2.User.Id]; dup {
				continue
			}

			delta := abs(r1.Rank - r2.Rank)
			if delta < r1.Delta && delta < r2.Delta {
				if bestIdx == -1 || delta < bestDelta {
					bestIdx = j
					bestDelta = delta
				}
			}
		}

		if bestIdx != -1 {
			r2 := requests[bestIdx]
			consumed[i] = true
			consumed[bestIdx] = true
			consumedUsers[r1.User.Id] = struct{}{}
			consumedUsers[r2.User.Id] = struct{}{}
			matches = append(matches, match{i: r1, j: r2})
		}
	}

	return matches, nil
}

// Start wires the matchmaker to Postgres and blocks running scans. Database
// connectivity is established with retries: if Postgres is unavailable at
// boot, the process waits and reconnects instead of exiting, and transient
// outages later are absorbed by the run loop's backoff.
func Start(stop <-chan struct{}) {
	repo := makeRepo()
	pool := DbPool{repo: repo}

	tickTimeStr := os.Getenv("TENGEN_MATCHMAKE_TICK_TIME_MS")
	tickTimeMs, err := strconv.Atoi(tickTimeStr)
	if err != nil {
		log.Fatalf("Could not parse TENGEN_MATCHMAKE_TICK_TIME_MS")
	}
	tickTime := time.Duration(tickTimeMs) * time.Millisecond

	log.Printf("starting matchmaker (tick every %s)", tickTime)
	m := newMatchmaker(pool, tickTime)
	m.run(stop)
}

func abs(n int) int {
	if n < 0 {
		return -1 * n
	}
	return n
}

func makeRepo() *repository.Repository {
	port, err := strconv.Atoi(os.Getenv("TENGEN_DB_PORT"))
	if err != nil {
		log.Fatal("Could not parse TENGEN_DB_PORT")
	}

	config := db.PostgresDBConfig{
		Host:     os.Getenv("TENGEN_DB_HOST"),
		Port:     port,
		User:     os.Getenv("TENGEN_DB_USER"),
		Database: os.Getenv("TENGEN_DB_DATABASE"),
		Password: os.Getenv("TENGEN_DB_PASSWORD"),
	}

	// Retry forever at startup so the matchmaker can be launched before its
	// database and recover on its own.
	handle, err := db.OpenWithRetry(config, 0)
	if err != nil {
		log.Fatal("Unable to connect to DB: ", err)
	}

	ps := pubsub.NewDbPubSub(config.Url())
	ps.Start()

	return repository.NewRepository(handle, ps)
}
