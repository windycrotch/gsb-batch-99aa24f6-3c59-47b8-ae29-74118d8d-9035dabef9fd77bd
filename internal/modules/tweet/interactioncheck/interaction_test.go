package interactioncheck_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"

	tweetaction "twitter_clone/internal/modules/tweet/action"
	tweetbookmark "twitter_clone/internal/modules/tweet/bookmark"
	"twitter_clone/internal/pkg/apperror"
)

// TestInteraction is the acceptance probe named by the task toolchain:
//
//	go test ./internal/modules/tweet/... -run TestInteraction -count=1
//
// It covers A1 (idempotency), A2 (like/dislike switch invariant),
// A3 (50-user concurrency, zero deviation), A4 (cursor stability under
// concurrent adds/deletes), A5 (invalid cursor -> 4xx) and A8 (baseline).
func TestInteraction(t *testing.T) {
	p := skipIfNoDB(t)

	actionSvc := tweetaction.NewTweetActionService(tweetaction.NewUserActionRepository(p))
	bookmarkSvc := tweetbookmark.NewBookMarkService(tweetbookmark.NewBookMarkRepository(p))

	mustOK := func(t *testing.T, ae *apperror.AppError, what string) {
		t.Helper()
		if ae != nil {
			t.Fatalf("%s failed: [%s] %s", what, ae.Type, ae.Message)
		}
	}

	// ------------------------------------------------------------------ A1
	t.Run("A1_idempotent_operations_http", func(t *testing.T) {
		h := newHTTPHarness(p)
		uid := createUser(t, p)
		tid := createTweet(t, p, uid)
		likePath := fmt.Sprintf("/tweets/%d/like", tid)
		bmPath := fmt.Sprintf("/tweets/%d/bookmark", tid)
		reactPath := fmt.Sprintf("/tweets/%d/reaction", tid)

		// Repeated like: identical business result, count grows once.
		r1 := h.do(t, http.MethodPost, likePath, uid)
		if r1.Code != http.StatusOK {
			t.Fatalf("first like: status=%d body=%s", r1.Code, r1.Body.String())
		}
		body1 := r1.Body.String()
		r2 := h.do(t, http.MethodPost, likePath, uid)
		if r2.Code != http.StatusOK {
			t.Fatalf("duplicate like: status=%d body=%s", r2.Code, r2.Body.String())
		}
		if r2.Body.String() != body1 {
			t.Fatalf("duplicate like returned a different business result:\nfirst=%s\nsecond=%s", body1, r2.Body.String())
		}
		assertCountsMatchRecords(t, p, tid)
		if c := readTweetCounts(t, p, tid); c.LikeCount != 1 || c.DislikeCount != 0 {
			t.Fatalf("after duplicate like counts=%+v, want like=1 dislike=0", c)
		}

		// Repeated bookmark: count grows once, both calls succeed.
		b1 := h.do(t, http.MethodPost, bmPath, uid)
		if b1.Code != http.StatusCreated {
			t.Fatalf("first bookmark: status=%d body=%s", b1.Code, b1.Body.String())
		}
		b2 := h.do(t, http.MethodPost, bmPath, uid)
		if b2.Code < 200 || b2.Code >= 300 {
			t.Fatalf("duplicate bookmark: status=%d body=%s", b2.Code, b2.Body.String())
		}
		assertCountsMatchRecords(t, p, tid)
		if c := readTweetCounts(t, p, tid); c.BookmarkCount != 1 {
			t.Fatalf("after duplicate bookmark bookmark_count=%d, want 1", c.BookmarkCount)
		}

		// Repeated unbookmark (cancel bookmark) is idempotent success.
		u1 := h.do(t, http.MethodDelete, bmPath, uid)
		if u1.Code != http.StatusOK {
			t.Fatalf("first unbookmark: status=%d body=%s", u1.Code, u1.Body.String())
		}
		u2 := h.do(t, http.MethodDelete, bmPath, uid)
		if u2.Code != http.StatusOK {
			t.Fatalf("duplicate unbookmark: status=%d body=%s", u2.Code, u2.Body.String())
		}
		assertCountsMatchRecords(t, p, tid)
		if c := readTweetCounts(t, p, tid); c.BookmarkCount != 0 {
			t.Fatalf("after duplicate unbookmark bookmark_count=%d, want 0", c.BookmarkCount)
		}

		// Repeated cancel-reaction (unlike) is idempotent success.
		d1 := h.do(t, http.MethodDelete, reactPath, uid)
		if d1.Code != http.StatusOK {
			t.Fatalf("first remove reaction: status=%d body=%s", d1.Code, d1.Body.String())
		}
		d2 := h.do(t, http.MethodDelete, reactPath, uid)
		if d2.Code != http.StatusOK {
			t.Fatalf("duplicate remove reaction: status=%d body=%s", d2.Code, d2.Body.String())
		}
		assertCountsMatchRecords(t, p, tid)
		if c := readTweetCounts(t, p, tid); c.LikeCount != 0 || c.DislikeCount != 0 {
			t.Fatalf("after duplicate remove reaction counts=%+v, want 0/0", c)
		}
	})

	// ------------------------------------------------------------------ A2
	t.Run("A2_like_dislike_switch_invariant", func(t *testing.T) {
		uid := createUser(t, p)
		tid := createTweet(t, p, uid)

		mustOK(t, actionSvc.Like(uid, tid), "like")
		if c := readTweetCounts(t, p, tid); c.LikeCount != 1 || c.DislikeCount != 0 {
			t.Fatalf("after like counts=%+v", c)
		}

		mustOK(t, actionSvc.Dislike(uid, tid), "dislike switch")
		c := readTweetCounts(t, p, tid)
		if c.LikeCount != 0 || c.DislikeCount != 1 {
			t.Fatalf("after like->dislike counts=%+v, want 0/1", c)
		}
		assertCountsMatchRecords(t, p, tid)

		// Repeating the same dislike must not grow anything.
		mustOK(t, actionSvc.Dislike(uid, tid), "dislike repeat")
		c = readTweetCounts(t, p, tid)
		if c.LikeCount != 0 || c.DislikeCount != 1 {
			t.Fatalf("after repeated dislike counts=%+v, want 0/1", c)
		}

		// Switch back.
		mustOK(t, actionSvc.Like(uid, tid), "like switch back")
		c = readTweetCounts(t, p, tid)
		if c.LikeCount != 1 || c.DislikeCount != 0 {
			t.Fatalf("after dislike->like counts=%+v, want 1/0", c)
		}
		assertCountsMatchRecords(t, p, tid)

		// Cancel then cancel again: never negative, always reconciled.
		mustOK(t, actionSvc.RemoveReaction(uid, tid), "remove")
		mustOK(t, actionSvc.RemoveReaction(uid, tid), "remove repeat")
		c = readTweetCounts(t, p, tid)
		if c.LikeCount < 0 || c.DislikeCount < 0 || c.LikeCount != 0 || c.DislikeCount != 0 {
			t.Fatalf("after double remove counts=%+v, want 0/0 non-negative", c)
		}
		assertCountsMatchRecords(t, p, tid)
	})

	// ------------------------------------------------------------------ A3
	t.Run("A3_concurrent_50_users_mixed_script", func(t *testing.T) {
		owner := createUser(t, p)
		tid := createTweet(t, p, owner)
		const n = 50
		users := make([]int64, n)
		for i := range users {
			users[i] = createUser(t, p)
		}

		var wg sync.WaitGroup
		start := make(chan struct{})
		var errMu sync.Mutex
		var opErrs []string

		for i, u := range users {
			wg.Add(1)
			go func(i int, u int64) {
				defer wg.Done()
				<-start
				recordErr := func(what string, ae *apperror.AppError) {
					if ae != nil {
						errMu.Lock()
						opErrs = append(opErrs, fmt.Sprintf("user=%d op=%s: %s", u, what, ae.Message))
						errMu.Unlock()
					}
				}

				recordErr("like", actionSvc.Like(u, tid))
				recordErr("bookmark", bookmarkSvc.Add(u, tid))

				if i%2 == 0 {
					// even users: like -> dislike
					recordErr("switch-to-dislike", actionSvc.Dislike(u, tid))
					// idempotent repeat of the final state
					recordErr("dislike-repeat", actionSvc.Dislike(u, tid))
				} else {
					// odd users: cancel the like
					recordErr("remove-reaction", actionSvc.RemoveReaction(u, tid))
					recordErr("remove-reaction-repeat", actionSvc.RemoveReaction(u, tid))
				}

				if i%3 == 0 {
					// 17 users (0,3,...,48) cancel their bookmark.
					recordErr("unbookmark", bookmarkSvc.Remove(u, tid))
					recordErr("unbookmark-repeat", bookmarkSvc.Remove(u, tid))
				} else {
					recordErr("bookmark-repeat", bookmarkSvc.Add(u, tid))
				}
			}(i, u)
		}

		close(start)
		wg.Wait()

		if len(opErrs) > 0 {
			limit := len(opErrs)
			if limit > 10 {
				limit = 10
			}
			t.Fatalf("concurrent operations returned errors (%d total): %v", len(opErrs), opErrs[:limit])
		}

		// Exact expected final state from the deterministic script:
		// 25 even users end with is_like=false; 25 odd users have no row;
		// 50 bookmarks added, 17 removed -> 33.
		want := tweetCounts{LikeCount: 0, DislikeCount: 25, BookmarkCount: 33}
		got := readTweetCounts(t, p, tid)
		if got != want {
			t.Fatalf("final counters=%+v, want exact %+v", got, want)
		}
		assertCountsMatchRecords(t, p, tid)
	})

	t.Run("A3b_50_concurrent_likes_distinct_users", func(t *testing.T) {
		owner := createUser(t, p)
		tid := createTweet(t, p, owner)
		const n = 50
		var wg sync.WaitGroup
		start := make(chan struct{})
		var errMu sync.Mutex
		var opErrs []string
		for i := 0; i < n; i++ {
			u := createUser(t, p)
			wg.Add(1)
			go func(u int64) {
				defer wg.Done()
				<-start
				if ae := actionSvc.Like(u, tid); ae != nil {
					errMu.Lock()
					opErrs = append(opErrs, ae.Message)
					errMu.Unlock()
				}
			}(u)
		}
		close(start)
		wg.Wait()
		if len(opErrs) > 0 {
			t.Fatalf("concurrent likes errors: %v", opErrs)
		}
		want := tweetCounts{LikeCount: 50}
		if got := readTweetCounts(t, p, tid); got != want {
			t.Fatalf("burst likes counters=%+v, want %+v", got, want)
		}
		assertCountsMatchRecords(t, p, tid)
	})

	t.Run("A3c_20_concurrent_duplicate_likes_same_user", func(t *testing.T) {
		owner := createUser(t, p)
		uid := createUser(t, p)
		tid := createTweet(t, p, owner)
		const n = 20
		var wg sync.WaitGroup
		start := make(chan struct{})
		var errMu sync.Mutex
		var opErrs []string
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if ae := actionSvc.Like(uid, tid); ae != nil {
					errMu.Lock()
					opErrs = append(opErrs, ae.Message)
					errMu.Unlock()
				}
			}()
		}
		close(start)
		wg.Wait()
		if len(opErrs) > 0 {
			t.Fatalf("duplicate concurrent likes errors: %v", opErrs)
		}
		want := tweetCounts{LikeCount: 1}
		if got := readTweetCounts(t, p, tid); got != want {
			t.Fatalf("same-user duplicate burst counters=%+v, want %+v", got, want)
		}
		assertCountsMatchRecords(t, p, tid)
	})

	// ------------------------------------------------------------------ A4
	t.Run("A4_cursor_completeness_and_order", func(t *testing.T) {
		uid := createUser(t, p)
		const m = 100
		now := time.Now()
		for i := 1; i <= m; i++ {
			tid := createTweet(t, p, uid)
			at := now.Add(-time.Duration(m-i) * time.Second)
			insertBookmarkWithTime(t, p, uid, tid, at)
		}

		want := canonicalBookmarkIDs(t, p, uid, nil, nil, 1000)
		got := followBookmarkPages(t, p, uid, 17) // non-divisor page size
		if len(got) != m {
			t.Fatalf("walked %d bookmarks, want %d", len(got), m)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("pagination order/completeness mismatch:\ngot=%v\nwant=%v", got, want)
		}
		assertNoDuplicates(t, got)
	})

	t.Run("A4_cursor_timestamp_tie_breaker", func(t *testing.T) {
		uid := createUser(t, p)
		same := time.Now().Add(-time.Hour).UTC()
		var ids []int64
		for i := 0; i < 6; i++ {
			tid := createTweet(t, p, uid)
			insertBookmarkWithTime(t, p, uid, tid, same)
			ids = append(ids, tid)
		}
		// All timestamps equal -> total order is tweet_id DESC.
		want := append([]int64(nil), ids...)
		sortIDsDesc(want)
		got := followBookmarkPages(t, p, uid, 2)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("tie-break pagination got=%v want=%v", got, want)
		}
		assertNoDuplicates(t, got)
	})

	t.Run("A4_no_duplicates_under_concurrent_mutation", func(t *testing.T) {
		uid := createUser(t, p)
		const m = 120
		now := time.Now()
		seeded := make([]int64, 0, m)
		for i := 0; i < m; i++ {
			tid := createTweet(t, p, uid)
			at := now.Add(-time.Duration(m-i) * time.Second)
			insertBookmarkWithTime(t, p, uid, tid, at)
			seeded = append(seeded, tid)
		}

		stop := make(chan struct{})
		var mutWg sync.WaitGroup
		mutWg.Add(1)
		go func() {
			defer mutWg.Done()
			step := int64(0)
			for {
				select {
				case <-stop:
					return
				default:
				}
				step++
				// Insert a brand-new bookmark (newest position) directly.
				newTid := nextID()
				_, _ = p.Exec(context.Background(),
					`INSERT INTO tweets (id, user_id, content) VALUES ($1,$2,'chaos new tweet')`,
					newTid, uid)
				_, _ = p.Exec(context.Background(),
					`INSERT INTO tweet_bookmarks (user_id, tweet_id, created_at) VALUES ($1,$2,NOW())
					 ON CONFLICT DO NOTHING`, uid, newTid)
				// Delete one seeded bookmark (possibly not yet traversed).
				victim := seeded[step%int64(len(seeded))]
				_, _ = p.Exec(context.Background(),
					`DELETE FROM tweet_bookmarks WHERE user_id=$1 AND tweet_id=$2`, uid, victim)
			}
		}()

		var got []int64
		cursor := ""
		for page := 0; page < 200; page++ {
			res, ae := bookmarkSvc.List(uid, 10, cursor)
			if ae != nil {
				close(stop)
				mutWg.Wait()
				t.Fatalf("chaos pagination page %d: %s", page, ae.Message)
			}
			for _, it := range res.Bookmarks {
				got = append(got, it.ID)
			}
			if res.NextCursor == nil || *res.NextCursor == "" {
				break
			}
			cursor = *res.NextCursor
			time.Sleep(2 * time.Millisecond) // let the mutator interleave
		}
		close(stop)
		mutWg.Wait()

		assertNoDuplicates(t, got)

		// A fresh walk after the chaos must cover the current set in order.
		final := followBookmarkPages(t, p, uid, 10)
		wantFinal := canonicalBookmarkIDs(t, p, uid, nil, nil, 10000)
		if !reflect.DeepEqual(final, wantFinal) {
			t.Fatalf("post-chaos full walk mismatch (len got=%d want=%d)", len(final), len(wantFinal))
		}
	})

	t.Run("A4_keyset_seek_after_mutation_between_pages", func(t *testing.T) {
		uid := createUser(t, p)
		const m = 60
		now := time.Now()
		seeded := make([]int64, 0, m)
		for i := 1; i <= m; i++ {
			tid := createTweet(t, p, uid)
			at := now.Add(-time.Duration(m-i) * time.Second)
			insertBookmarkWithTime(t, p, uid, tid, at)
			seeded = append(seeded, tid)
		}

		page1, ae := bookmarkSvc.List(uid, 20, "")
		mustOK(t, ae, "page1")
		if len(page1.Bookmarks) != 20 || page1.NextCursor == nil {
			t.Fatalf("page1 len=%d next=%v", len(page1.Bookmarks), page1.NextCursor)
		}
		page1IDs := make(map[int64]bool, len(page1.Bookmarks))
		for _, it := range page1.Bookmarks {
			page1IDs[it.ID] = true
		}

		// Mutate the not-yet-traversed region: remove a mid-list item and
		// add two newer bookmarks through the idempotent service path.
		victim := seeded[34] // roughly the 26th newest
		mustOK(t, bookmarkSvc.Remove(uid, victim), "mutate remove")
		for i := 0; i < 2; i++ {
			nt := createTweet(t, p, uid)
			mustOK(t, bookmarkSvc.Add(uid, nt), "mutate add")
		}

		// Decode the page-1 cursor and compute the exact expected next page
		// straight from the database with the same keyset predicate.
		afterAt, afterID, derr := tweetbookmark.DecodeCursor(*page1.NextCursor)
		if derr != nil {
			t.Fatalf("decode page1 cursor: %v", derr)
		}
		wantPage2 := canonicalBookmarkIDs(t, p, uid, afterAt, afterID, 20)

		page2, ae := bookmarkSvc.List(uid, 20, *page1.NextCursor)
		mustOK(t, ae, "page2")
		gotPage2 := make([]int64, 0, len(page2.Bookmarks))
		for _, it := range page2.Bookmarks {
			gotPage2 = append(gotPage2, it.ID)
			if page1IDs[it.ID] {
				t.Fatalf("item %d from page1 reappeared on page2 (duplicate)", it.ID)
			}
		}
		if !reflect.DeepEqual(gotPage2, wantPage2) {
			t.Fatalf("page2 keyset mismatch:\ngot=%v\nwant=%v", gotPage2, wantPage2)
		}
	})

	// ------------------------------------------------------------------ A5
	t.Run("A5_invalid_cursor_returns_4xx", func(t *testing.T) {
		h := newHTTPHarness(p)
		uid := createUser(t, p)

		invalidCursors := []string{
			"!!!not-a-cursor!!!",
			"not-a-valid-cursor-value",
			base64.StdEncoding.EncodeToString([]byte("just-one-part")),
			base64.StdEncoding.EncodeToString([]byte("0|1")),
			base64.StdEncoding.EncodeToString([]byte("abc|def")),
			base64.RawURLEncoding.EncodeToString([]byte("123|")),
			"%%%not-base64", // literal percent characters, properly escaped below
		}
		for _, cur := range invalidCursors {
			// QueryEscape so characters like '%' reach the cursor decoder as
			// literal cursor content instead of corrupting query parsing.
			path := "/tweets/bookmarks?limit=10&cursor=" + url.QueryEscape(cur)
			rec := h.do(t, http.MethodGet, path, uid)
			if rec.Code < 400 || rec.Code >= 500 {
				t.Errorf("cursor %q: expected 4xx, got %d body=%s", cur, rec.Code, rec.Body.String())
				continue
			}
			var body map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Errorf("cursor %q: error body is not JSON: %v", cur, err)
				continue
			}
			if sc, _ := body["status_code"].(float64); sc != 400 {
				t.Errorf("cursor %q: status_code=%v, want 400 (body=%s)", cur, body["status_code"], rec.Body.String())
			}
		}

		// A valid cursor from a real page must keep working (200).
		tid := createTweet(t, p, uid)
		mustOK(t, bookmarkSvc.Add(uid, tid), "seed bookmark for cursor")
		first, ae := bookmarkSvc.List(uid, 10, "")
		mustOK(t, ae, "valid first page")
		if first.NextCursor == nil {
			t.Fatal("expected a next cursor for non-empty page")
		}
		rec := h.do(t, http.MethodGet, "/tweets/bookmarks?cursor="+*first.NextCursor, uid)
		if rec.Code != http.StatusOK {
			t.Fatalf("valid cursor: expected 200 got %d body=%s", rec.Code, rec.Body.String())
		}

		// Legacy standard-base64 cursor containing '+' sent unencoded through
		// the query string must still decode (query parsing turns '+' into
		// space; the codec repairs it).
		legacy := base64.StdEncoding.EncodeToString([]byte(
			fmt.Sprintf("%d|%d", time.Now().UnixNano(), 123456)))
		rec = h.do(t, http.MethodGet, "/tweets/bookmarks?cursor="+legacy, uid)
		if rec.Code != http.StatusOK {
			t.Fatalf("legacy cursor tolerance: expected 200 got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	// ------------------------------------------------------------------ A8
	t.Run("A8_baseline_single_ops_consistent", func(t *testing.T) {
		uid := createUser(t, p)
		tid := createTweet(t, p, uid)
		mustOK(t, actionSvc.Like(uid, tid), "baseline like")
		mustOK(t, bookmarkSvc.Add(uid, tid), "baseline bookmark")
		assertCountsMatchRecords(t, p, tid)
		c := readTweetCounts(t, p, tid)
		if c.LikeCount != 1 || c.BookmarkCount != 1 || c.DislikeCount != 0 {
			t.Fatalf("baseline counts=%+v", c)
		}
	})
}

func assertNoDuplicates(t *testing.T, ids []int64) {
	t.Helper()
	seen := make(map[int64]int, len(ids))
	for _, id := range ids {
		seen[id]++
	}
	for id, n := range seen {
		if n > 1 {
			t.Fatalf("bookmark tweet id %d appeared %d times across pages", id, n)
		}
	}
}

func sortIDsDesc(ids []int64) {
	// insertion-free tiny sort via sort package would be cleaner; use sort.
	for i := 1; i < len(ids); i++ {
		for j := i; j > 0 && ids[j] > ids[j-1]; j-- {
			ids[j], ids[j-1] = ids[j-1], ids[j]
		}
	}
}
