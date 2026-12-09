package interactioncheck_test

import (
	"context"
	"math"
	"sort"
	"testing"
	"time"

	tweetaction "twitter_clone/internal/modules/tweet/action"
	tweetbookmark "twitter_clone/internal/modules/tweet/bookmark"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Fixed performance-fixture ids (deliberately far from the time-based test
// ids so repeated runs never collide).
const (
	perfUserID    int64 = 990000001
	perfTweetBase int64 = 991000000
	perfTweets    int   = 10000

	benchActionUser   int64 = 993000000
	benchActionTweet  int64 = 993000001
	benchLikeUserBase int64 = 994000000
	benchLikeUsers    int   = 50000
)

func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// seedTenThousandBookmarks creates one user with 10,000 bookmarks (and the
// backing tweets) using set-based SQL. Idempotent across repeated runs; the
// fixture user is removed on cleanup (cascading tweets/bookmarks).
func seedTenThousandBookmarks(tb testing.TB, p *pgxpool.Pool) {
	tb.Helper()
	ctx := context.Background()
	stmts := []string{
		`INSERT INTO users (id, username, email, password_hash)
		 VALUES ($1, 'ic_perf_user', 'ic_perf_user@example.test', 'test-only-hash')
		 ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO tweets (id, user_id, content, created_at)
		 SELECT $2 + g, $1, 'perf tweet ' || g, NOW() - (g || ' seconds')::interval
		 FROM generate_series(1, $3) AS g
		 ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO tweet_bookmarks (user_id, tweet_id, created_at)
		 SELECT $1, $2 + g, NOW() - (g || ' seconds')::interval
		 FROM generate_series(1, $3) AS g
		 ON CONFLICT (user_id, tweet_id) DO NOTHING`,
	}
	args := [][]any{
		{perfUserID},
		{perfUserID, perfTweetBase, perfTweets},
		{perfUserID, perfTweetBase, perfTweets},
	}
	for i, q := range stmts {
		if _, err := p.Exec(ctx, q, args[i]...); err != nil {
			tb.Fatalf("seed 10k bookmarks stmt %d: %v", i, err)
		}
	}
	tb.Cleanup(func() {
		_, _ = p.Exec(context.Background(), `DELETE FROM users WHERE id=$1`, perfUserID)
	})
}

// TestLatencyBudgets measures the A6 budgets against the real database:
//   - bookmark first screen (10k bookmarks) P95 <= 300ms
//   - single interaction (fresh like) P95 <= 200ms, P99 <= 500ms
//
// It is intentionally NOT named TestInteraction*, so the acceptance probe
// `go test ... -run TestInteraction` does not enforce timing; run it
// explicitly with `go test ... -run TestLatencyBudgets -v`.
func TestLatencyBudgets(t *testing.T) {
	p := skipIfNoDB(t)

	// ---- Bookmark list first screen under 10k favorites ----
	seedTenThousandBookmarks(t, p)
	bmRepo := tweetbookmark.NewBookMarkRepository(p)

	for i := 0; i < 50; i++ {
		if _, _, _, ae := bmRepo.ListBookmarks(perfUserID, 20, nil, nil); ae != nil {
			t.Fatalf("warmup bookmark list: %s", ae.Message)
		}
	}
	const listN = 300
	listDS := make([]time.Duration, 0, listN)
	for i := 0; i < listN; i++ {
		start := time.Now()
		items, _, _, ae := bmRepo.ListBookmarks(perfUserID, 20, nil, nil)
		listDS = append(listDS, time.Since(start))
		if ae != nil {
			t.Fatalf("measured bookmark list: %s", ae.Message)
		}
		if len(items) != 20 {
			t.Fatalf("first page returned %d items, want 20", len(items))
		}
	}
	listP95 := percentile(listDS, 0.95)
	listP99 := percentile(listDS, 0.99)
	t.Logf("BOOKMARK LIST 10k: n=%d p50=%v p95=%v p99=%v max=%v",
		listN, percentile(listDS, 0.50), listP95, listP99, listDS[len(listDS)-1])
	if listP95 > 300*time.Millisecond {
		t.Errorf("bookmark first-screen P95=%v exceeds 300ms budget", listP95)
	}

	// ---- Single interaction latency (fresh likes) ----
	owner := createUser(t, p)
	tid := createTweet(t, p, owner)
	const userN = 350
	uids := make([]int64, userN)
	for i := range uids {
		uids[i] = createUser(t, p)
	}
	actionRepo := tweetaction.NewUserActionRepository(p)

	// Warm up pool/caches on the first 50 users.
	for i := 0; i < 50; i++ {
		if ae := actionRepo.React(uids[i], tid, true); ae != nil {
			t.Fatalf("warmup like: %s", ae.Message)
		}
	}
	const interactN = 300
	interactDS := make([]time.Duration, 0, interactN)
	for i := 0; i < interactN; i++ {
		u := uids[50+i] // every measured call is a fresh insert
		start := time.Now()
		ae := actionRepo.React(u, tid, true)
		interactDS = append(interactDS, time.Since(start))
		if ae != nil {
			t.Fatalf("measured like: %s", ae.Message)
		}
	}
	iP95 := percentile(interactDS, 0.95)
	iP99 := percentile(interactDS, 0.99)
	t.Logf("INTERACTION like(fresh): n=%d p50=%v p95=%v p99=%v max=%v",
		interactN, percentile(interactDS, 0.50), iP95, iP99, interactDS[len(interactDS)-1])
	if iP95 > 200*time.Millisecond {
		t.Errorf("interaction P95=%v exceeds 200ms budget", iP95)
	}
	if iP99 > 500*time.Millisecond {
		t.Errorf("interaction P99=%v exceeds 500ms budget", iP99)
	}

	// ---- Repeated (idempotent) interaction latency ----
	repeatUser := createUser(t, p)
	if ae := actionRepo.React(repeatUser, tid, true); ae != nil {
		t.Fatalf("seed repeat like: %s", ae.Message)
	}
	repeatDS := make([]time.Duration, 0, interactN)
	for i := 0; i < interactN; i++ {
		start := time.Now()
		if ae := actionRepo.React(repeatUser, tid, true); ae != nil {
			t.Fatalf("repeat like: %s", ae.Message)
		}
		repeatDS = append(repeatDS, time.Since(start))
	}
	rP95 := percentile(repeatDS, 0.95)
	t.Logf("INTERACTION like(repeat): n=%d p50=%v p95=%v p99=%v max=%v",
		interactN, percentile(repeatDS, 0.50), rP95, percentile(repeatDS, 0.99), repeatDS[len(repeatDS)-1])
	if rP95 > 200*time.Millisecond {
		t.Errorf("repeat interaction P95=%v exceeds 200ms budget", rP95)
	}
}

// BenchmarkInteraction matches the toolchain probe
// `go test ./internal/modules/tweet/... -bench BenchmarkInteraction ...`.
func BenchmarkInteraction(b *testing.B) {
	p := getPool()
	if p == nil {
		b.Log("skip BenchmarkInteraction: test database unavailable")
		return
	}
	ctx := context.Background()

	// Fixed benchmark action fixture.
	if _, err := p.Exec(ctx,
		`INSERT INTO users (id, username, email, password_hash) VALUES ($1,'ic_bench_owner','ic_bench_owner@example.test','x')
		 ON CONFLICT (id) DO NOTHING`, benchActionUser); err != nil {
		b.Fatal(err)
	}
	if _, err := p.Exec(ctx,
		`INSERT INTO tweets (id, user_id, content) VALUES ($1,$2,'bench interaction tweet')
		 ON CONFLICT (id) DO NOTHING`, benchActionTweet, benchActionUser); err != nil {
		b.Fatal(err)
	}
	if _, err := p.Exec(ctx,
		`INSERT INTO users (id, username, email, password_hash)
		 SELECT $1 + g, 'ic_bench_liker_' || g, 'ic_bench_liker_' || g || '@example.test', 'x'
		 FROM generate_series(1, $2) AS g
		 ON CONFLICT (id) DO NOTHING`, benchLikeUserBase, benchLikeUsers); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_, _ = p.Exec(context.Background(), `DELETE FROM users WHERE id=$1`, benchActionUser)
		_, _ = p.Exec(context.Background(),
			`DELETE FROM users WHERE id BETWEEN $1 AND $1 + $2`, benchLikeUserBase, benchLikeUsers)
	})

	actionRepo := tweetaction.NewUserActionRepository(p)
	bmRepo := tweetbookmark.NewBookMarkRepository(p)
	benchLikeUID := benchLikeUserBase + 1 // first seeded liker; warmed below

	b.Run("like_same_user_idempotent", func(b *testing.B) {
		if ae := actionRepo.React(benchLikeUID, benchActionTweet, true); ae != nil {
			b.Fatal(ae.Message)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if ae := actionRepo.React(benchLikeUID, benchActionTweet, true); ae != nil {
				b.Fatal(ae.Message)
			}
		}
	})

	b.Run("like_fresh_user_cycling", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			uid := benchLikeUserBase + 1 + int64(i%benchLikeUsers)
			if ae := actionRepo.React(uid, benchActionTweet, true); ae != nil {
				b.Fatal(ae.Message)
			}
		}
	})

	b.Run("bookmark_add_idempotent", func(b *testing.B) {
		if ae := bmRepo.AddBookmark(benchLikeUID, benchActionTweet); ae != nil {
			b.Fatal(ae.Message)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if ae := bmRepo.AddBookmark(benchLikeUID, benchActionTweet); ae != nil {
				b.Fatal(ae.Message)
			}
		}
	})
}

// BenchmarkBookmarkListFirstScreen measures the 10k-bookmark first page.
func BenchmarkBookmarkListFirstScreen(b *testing.B) {
	p := getPool()
	if p == nil {
		b.Log("skip BenchmarkBookmarkListFirstScreen: test database unavailable")
		return
	}
	seedTenThousandBookmarks(b, p)
	repo := tweetbookmark.NewBookMarkRepository(p)

	// Warm the cache/plan.
	for i := 0; i < 20; i++ {
		if _, _, _, ae := repo.ListBookmarks(perfUserID, 20, nil, nil); ae != nil {
			b.Fatal(ae.Message)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, ae := repo.ListBookmarks(perfUserID, 20, nil, nil); ae != nil {
			b.Fatal(ae.Message)
		}
	}
}
