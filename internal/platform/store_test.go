package platform

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	db, err := openDB(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return &Store{db: db, secret: []byte("test-secret")}
}

func mustPlayer(t *testing.T, s *Store, name string) int64 {
	t.Helper()
	id, err := s.CreatePlayer(name, "hash", false)
	if err != nil {
		t.Fatalf("CreatePlayer: %v", err)
	}
	return id
}

func scoreOf(t *testing.T, s *Store, username string) int {
	t.Helper()
	rows, err := s.Scoreboard()
	if err != nil {
		t.Fatalf("Scoreboard: %v", err)
	}
	for _, r := range rows {
		if r.Username == username {
			return r.Score
		}
	}
	t.Fatalf("player %q not on scoreboard", username)
	return 0
}

// Concurrent submissions of the same flag must score exactly once.
func TestConcurrentSolveScoresOnce(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "alice")
	epoch := s.LedgerEpoch()

	const n = 50
	var wg sync.WaitGroup
	inserted := make(chan bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.RecordSolve(pid, "L-01", "low", 100, epoch)
			if err != nil {
				t.Errorf("RecordSolve: %v", err)
				return
			}
			inserted <- ok
		}()
	}
	wg.Wait()
	close(inserted)

	wins := 0
	for ok := range inserted {
		if ok {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("expected exactly 1 winning insert, got %d", wins)
	}
	if got := scoreOf(t, s, "alice"); got != 100 {
		t.Fatalf("score = %d, want 100", got)
	}
}

// Concurrent unlock attempts of the same hint must charge exactly once.
func TestConcurrentSameHintChargedOnce(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "bob")
	epoch := s.LedgerEpoch()
	if _, err := s.RecordSolve(pid, "L-01", "low", 100, epoch); err != nil {
		t.Fatal(err)
	}

	const n = 50
	var wg sync.WaitGroup
	outcomes := make(chan HintOutcome, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o, err := s.UnlockHint(pid, "L-01", "low", 0, 25, epoch)
			if err != nil {
				t.Errorf("UnlockHint: %v", err)
				return
			}
			outcomes <- o
		}()
	}
	wg.Wait()
	close(outcomes)

	charged := 0
	for o := range outcomes {
		if o == HintUnlocked {
			charged++
		}
	}
	if charged != 1 {
		t.Fatalf("expected exactly 1 charged unlock, got %d", charged)
	}
	if got := scoreOf(t, s, "bob"); got != 75 {
		t.Fatalf("score = %d, want 75", got)
	}
}

// Concurrent unlocks of distinct hints must never overdraw the balance:
// at most floor(100/25)=4 unlocks may succeed and the score stays >= 0.
func TestConcurrentHintUnlockNeverOverdraws(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "carol")
	epoch := s.LedgerEpoch()
	if _, err := s.RecordSolve(pid, "L-01", "low", 100, epoch); err != nil {
		t.Fatal(err)
	}

	const n = 50 // 50 distinct hints, 25 pts each, only 100 pts available
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := s.UnlockHint(pid, "L-01", "low", idx, 25, epoch)
			if err != nil && !errors.Is(err, ErrInsufficientFunds) {
				errs <- fmt.Errorf("idx %d: %w", idx, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	unlocked := s.HintsUnlocked(pid, "L-01", "low")
	if len(unlocked) != 4 {
		t.Fatalf("expected exactly 4 unlocks, got %d", len(unlocked))
	}
	if got := scoreOf(t, s, "carol"); got != 0 {
		t.Fatalf("score = %d, want 0 (never negative)", got)
	}
}

// A failed unlock (insufficient funds) must leave no unlock record behind.
func TestInsufficientFundsLeavesNoRecord(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "dave")
	epoch := s.LedgerEpoch()

	if _, err := s.UnlockHint(pid, "L-01", "low", 0, 25, epoch); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("err = %v, want ErrInsufficientFunds", err)
	}
	if got := len(s.HintsUnlocked(pid, "L-01", "low")); got != 0 {
		t.Fatalf("found %d unlock records after rejected unlock", got)
	}
	if got := scoreOf(t, s, "dave"); got != 0 {
		t.Fatalf("score = %d, want 0", got)
	}
}

// Writes issued before an admin reset must not change the new ledger.
func TestResetInvalidatesInFlightWrites(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "erin")
	epoch := s.LedgerEpoch()

	// In-flight request: stamped with the pre-reset epoch.
	if err := s.ResetScoreboard(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RecordSolve(pid, "L-01", "low", 100, epoch); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("RecordSolve err = %v, want ErrStaleEpoch", err)
	}
	if _, err := s.UnlockHint(pid, "L-01", "low", 0, 25, epoch); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("UnlockHint err = %v, want ErrStaleEpoch", err)
	}
	if got := scoreOf(t, s, "erin"); got != 0 {
		t.Fatalf("score = %d after reset, want 0", got)
	}

	// Requests issued after the reset (fresh epoch) work normally.
	epoch2 := s.LedgerEpoch()
	if epoch2 == epoch {
		t.Fatal("epoch did not advance after reset")
	}
	ok, err := s.RecordSolve(pid, "L-01", "low", 100, epoch2)
	if err != nil || !ok {
		t.Fatalf("post-reset RecordSolve: ok=%v err=%v", ok, err)
	}
	if got := scoreOf(t, s, "erin"); got != 100 {
		t.Fatalf("score = %d, want 100", got)
	}
}

// Reset itself must be atomic and survive concurrent writers.
func TestResetConcurrentWithWrites(t *testing.T) {
	s := newTestStore(t)
	pid := mustPlayer(t, s, "frank")

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			epoch := s.LedgerEpoch()
			s.RecordSolve(pid, "L-01", fmt.Sprintf("lvl%d", i%3), 100, epoch) //nolint:errcheck
			s.UnlockHint(pid, "L-01", "low", i, 25, epoch)                    //nolint:errcheck
			if i%7 == 0 {
				s.ResetScoreboard() //nolint:errcheck
			}
		}(i)
	}
	wg.Wait()

	// The ledger must be internally consistent: score = solves - hints, and
	// never negative at any readable instant.
	rows, err := s.Scoreboard()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Score < 0 {
			t.Fatalf("negative score for %s: %d", r.Username, r.Score)
		}
	}
}

// The ledger and unlock records must survive a service restart.
func TestPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")

	db, err := openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{db: db, secret: []byte("k")}
	pid := mustPlayer(t, s, "grace")
	epoch := s.LedgerEpoch()
	if _, err := s.RecordSolve(pid, "L-01", "low", 100, epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UnlockHint(pid, "L-01", "low", 0, 25, epoch); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetScoreboard(); err != nil {
		t.Fatal(err)
	}
	epoch = s.LedgerEpoch()
	if _, err := s.RecordSolve(pid, "L-02", "medium", 200, epoch); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// Reopen: simulates a service restart.
	db2, err := openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	s2 := &Store{db: db2, secret: []byte("k")}
	if got := scoreOf(t, s2, "grace"); got != 200 {
		t.Fatalf("score after restart = %d, want 200", got)
	}
	if got := s2.LedgerEpoch(); got != epoch {
		t.Fatalf("epoch after restart = %d, want %d", got, epoch)
	}
	if got := len(s2.HintsUnlocked(pid, "L-01", "low")); got != 0 {
		t.Fatalf("pre-reset unlock records leaked across reset: %d", got)
	}
}

// 50 goroutines hammering mixed solve/unlock requests: ledger ops must meet
// the latency budget (P95 < 200ms, P99 < 500ms).
func TestMixedLoadLatency(t *testing.T) {
	s := newTestStore(t)
	const workers = 50
	const opsPerWorker = 20

	pids := make([]int64, workers)
	for i := range pids {
		pids[i] = mustPlayer(t, s, fmt.Sprintf("player%02d", i))
	}

	var mu sync.Mutex
	var lat []time.Duration
	record := func(d time.Duration) {
		mu.Lock()
		lat = append(lat, d)
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			pid := pids[w]
			for i := 0; i < opsPerWorker; i++ {
				epoch := s.LedgerEpoch()
				start := time.Now()
				if i%2 == 0 {
					s.RecordSolve(pid, "L-01", fmt.Sprintf("lvl-%d", i), 100, epoch) //nolint:errcheck
				} else {
					s.UnlockHint(pid, "L-01", "low", i, 25, epoch) //nolint:errcheck
				}
				record(time.Since(start))
			}
		}(w)
	}
	wg.Wait()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		idx := int(p*float64(len(lat))) - 1
		if idx < 0 {
			idx = 0
		}
		return lat[idx]
	}
	p95, p99 := pct(0.95), pct(0.99)
	t.Logf("ops=%d p95=%v p99=%v max=%v", len(lat), p95, p99, lat[len(lat)-1])
	if p95 > 200*time.Millisecond {
		t.Fatalf("P95 = %v, exceeds 200ms", p95)
	}
	if p99 > 500*time.Millisecond {
		t.Fatalf("P99 = %v, exceeds 500ms", p99)
	}
}
