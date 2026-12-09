// Package interactioncheck contains end-to-end style verification for the
// interaction count consistency and bookmark cursor work. It lives in a
// separate subpackage so it cannot collide with verification tests injected
// into the action/bookmark packages.
//
// The tests exercise the real repository/service/HTTP stack against a real
// PostgreSQL. The DSN is resolved from TEST_DATABASE_URL / DATABASE_URL /
// POSTGRES_* env vars and defaults to the local verification container
// (postgres://admin:admin@127.0.0.1:5440/twitter_clone). When no database is
// reachable the tests skip instead of failing, so `go test ./...` stays
// green in environments without Postgres.
package interactioncheck_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"twitter_clone/internal/modules/tweet"
	tweetaction "twitter_clone/internal/modules/tweet/action"
	tweetbookmark "twitter_clone/internal/modules/tweet/bookmark"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
)

var (
	poolOnce sync.Once
	pool     *pgxpool.Pool
	poolOK   bool

	idBase = time.Now().UnixNano() / 1000
	idSeq  atomic.Int64
)

// nextID returns a process-unique positive int64 id that does not collide
// with ids created by other test processes or earlier runs.
func nextID() int64 {
	return idBase + idSeq.Add(1)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func testDSN() string {
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		return dsn
	}
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		return dsn
	}
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		envOr("POSTGRES_USER", "admin"),
		envOr("POSTGRES_PASSWORD", "admin"),
		envOr("POSTGRES_HOST", "127.0.0.1"),
		envOr("POSTGRES_PORT", "5440"),
		envOr("POSTGRES_DB", "twitter_clone"),
	)
}

// getPool returns a connected pool or nil when the test database is unavailable.
func getPool() *pgxpool.Pool {
	poolOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		cfg, err := pgxpool.ParseConfig(testDSN())
		if err != nil {
			return
		}
		cfg.MaxConns = 50
		cfg.MinConns = 1

		p, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			return
		}
		if err := p.Ping(ctx); err != nil {
			p.Close()
			return
		}
		// The schema (tweets/tweet_likes/tweet_bookmarks) must exist.
		var ok bool
		if err := p.QueryRow(ctx, `SELECT to_regclass('public.tweets') IS NOT NULL`).Scan(&ok); err != nil || !ok {
			p.Close()
			return
		}
		pool = p
		poolOK = true
	})
	if !poolOK {
		return nil
	}
	return pool
}

func skipIfNoDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p := getPool()
	if p == nil {
		t.Skipf("test database unavailable; set TEST_DATABASE_URL (tried %s)", testDSN())
	}
	return p
}

// createUser inserts a minimal user row and registers cleanup.
func createUser(t *testing.T, p *pgxpool.Pool) int64 {
	t.Helper()
	uid := nextID()
	ctx := context.Background()
	_, err := p.Exec(ctx,
		`INSERT INTO users (id, username, email, password_hash)
		 VALUES ($1, $2, $3, 'test-only-hash')`,
		uid, fmt.Sprintf("ic_user_%d", uid), fmt.Sprintf("ic_user_%d@example.test", uid),
	)
	if err != nil {
		t.Fatalf("create user %d: %v", uid, err)
	}
	t.Cleanup(func() {
		_, _ = p.Exec(context.Background(), `DELETE FROM users WHERE id=$1`, uid)
	})
	return uid
}

// createTweet inserts a tweet owned by userID and registers cleanup.
func createTweet(t *testing.T, p *pgxpool.Pool, userID int64) int64 {
	t.Helper()
	tid := nextID()
	ctx := context.Background()
	_, err := p.Exec(ctx,
		`INSERT INTO tweets (id, user_id, content) VALUES ($1, $2, $3)`,
		tid, userID, fmt.Sprintf("interaction-check tweet %d", tid),
	)
	if err != nil {
		t.Fatalf("create tweet %d: %v", tid, err)
	}
	t.Cleanup(func() {
		// Cascades remove tweet_likes / tweet_bookmarks / tags links.
		_, _ = p.Exec(context.Background(), `DELETE FROM tweets WHERE id=$1`, tid)
	})
	return tid
}

// insertBookmarkWithTime creates a bookmark with an explicit收藏 time.
func insertBookmarkWithTime(t *testing.T, p *pgxpool.Pool, userID, tweetID int64, at time.Time) {
	t.Helper()
	if _, err := p.Exec(context.Background(),
		`INSERT INTO tweet_bookmarks (user_id, tweet_id, created_at) VALUES ($1,$2,$3)
		 ON CONFLICT (user_id, tweet_id) DO NOTHING`,
		userID, tweetID, at); err != nil {
		t.Fatalf("insert bookmark %d/%d: %v", userID, tweetID, err)
	}
}

type tweetCounts struct {
	LikeCount     int64
	DislikeCount  int64
	BookmarkCount int64
}

func readTweetCounts(t *testing.T, p *pgxpool.Pool, tweetID int64) tweetCounts {
	t.Helper()
	var c tweetCounts
	err := p.QueryRow(context.Background(),
		`SELECT like_count, dislike_count, bookmark_count FROM tweets WHERE id=$1`, tweetID,
	).Scan(&c.LikeCount, &c.DislikeCount, &c.BookmarkCount)
	if err != nil {
		t.Fatalf("read tweet counts %d: %v", tweetID, err)
	}
	return c
}

// recordCounts is the source-of-truth count of effective relation rows.
func recordCounts(t *testing.T, p *pgxpool.Pool, tweetID int64) tweetCounts {
	t.Helper()
	var c tweetCounts
	err := p.QueryRow(context.Background(), `
SELECT
  (SELECT count(*) FROM tweet_likes WHERE tweet_id=$1 AND is_like IS TRUE),
  (SELECT count(*) FROM tweet_likes WHERE tweet_id=$1 AND is_like IS FALSE),
  (SELECT count(*) FROM tweet_bookmarks WHERE tweet_id=$1)`,
		tweetID,
	).Scan(&c.LikeCount, &c.DislikeCount, &c.BookmarkCount)
	if err != nil {
		t.Fatalf("read record counts %d: %v", tweetID, err)
	}
	return c
}

// assertCountsMatchRecords fails unless the denormalized counters equal the
// effective relation records exactly (allowed deviation 0).
func assertCountsMatchRecords(t *testing.T, p *pgxpool.Pool, tweetID int64) {
	t.Helper()
	got := readTweetCounts(t, p, tweetID)
	want := recordCounts(t, p, tweetID)
	if got != want {
		t.Fatalf("count drift on tweet %d: tweet counters=%+v records=%+v", tweetID, got, want)
	}
}

// httpHarness wires the real tweet handler (action + bookmark only) behind a
// test auth middleware that derives userID from X-Test-User-ID.
type httpHarness struct {
	e *echo.Echo
}

func newHTTPHarness(p *pgxpool.Pool) *httpHarness {
	actionRepo := tweetaction.NewUserActionRepository(p)
	actionSvc := tweetaction.NewTweetActionService(actionRepo)
	bookmarkRepo := tweetbookmark.NewBookMarkRepository(p)
	bookmarkSvc := tweetbookmark.NewBookMarkService(bookmarkRepo)

	h := tweet.NewTweetHandler(nil, actionSvc, nil, bookmarkSvc)

	e := echo.New()
	e.HideBanner = true
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			uid, err := strconv.ParseInt(c.Request().Header.Get("X-Test-User-ID"), 10, 64)
			if err != nil || uid <= 0 {
				return c.JSON(http.StatusUnauthorized, map[string]string{"error": "missing/invalid X-Test-User-ID"})
			}
			c.Set("userID", uid)
			return next(c)
		}
	})

	e.POST("/tweets/:tweet_id/like", h.Like)
	e.POST("/tweets/:tweet_id/dislike", h.Dislike)
	e.DELETE("/tweets/:tweet_id/reaction", h.RemoveReaction)
	e.POST("/tweets/:tweet_id/bookmark", h.Bookmark)
	e.DELETE("/tweets/:tweet_id/bookmark", h.Unbookmark)
	e.GET("/tweets/bookmarks", h.ListBookmarks)

	return &httpHarness{e: e}
}

func (h *httpHarness) do(t *testing.T, method, path string, userID int64) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("X-Test-User-ID", strconv.FormatInt(userID, 10))
	rec := httptest.NewRecorder()
	h.e.ServeHTTP(rec, req)
	return rec
}

// canonicalBookmarkIDs returns the bookmark tweet ids in the exact canonical
// keyset order (b.created_at DESC, b.tweet_id DESC), optionally seeking after
// the given cursor keys. This is the ground-truth ordering used to assert
// pagination completeness and cursor seeks.
func canonicalBookmarkIDs(t *testing.T, p *pgxpool.Pool, userID int64, afterAt *time.Time, afterID *int64, limit int) []int64 {
	t.Helper()
	ctx := context.Background()
	var (
		rows pgx.Rows
		err  error
	)
	if afterAt != nil && afterID != nil {
		rows, err = p.Query(ctx, `
			SELECT b.tweet_id
			FROM tweet_bookmarks b
			WHERE b.user_id = $1
			  AND (b.created_at, b.tweet_id) < ($2, $3)
			ORDER BY b.created_at DESC, b.tweet_id DESC
			LIMIT $4`, userID, *afterAt, *afterID, limit)
	} else {
		rows, err = p.Query(ctx, `
			SELECT b.tweet_id
			FROM tweet_bookmarks b
			WHERE b.user_id = $1
			ORDER BY b.created_at DESC, b.tweet_id DESC
			LIMIT $2`, userID, limit)
	}
	if err != nil {
		t.Fatalf("canonical bookmark query: %v", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("canonical bookmark scan: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("canonical bookmark rows: %v", err)
	}
	return ids
}

// followBookmarkPages walks the cursor chain through the service layer and
// returns every bookmark tweet id in traversal order. It fails on a cycle or
// an over-long chain.
func followBookmarkPages(t *testing.T, p *pgxpool.Pool, userID int64, limit int) []int64 {
	t.Helper()
	svc := tweetbookmark.NewBookMarkService(tweetbookmark.NewBookMarkRepository(p))
	var ids []int64
	cursor := ""
	seenCursor := map[string]bool{}
	for page := 0; page < 500; page++ {
		res, appErr := svc.List(userID, limit, cursor)
		if appErr != nil {
			t.Fatalf("bookmark list page %d cursor=%q: %s", page, cursor, appErr.Message)
		}
		for _, it := range res.Bookmarks {
			ids = append(ids, it.ID)
		}
		if res.NextCursor == nil || *res.NextCursor == "" {
			return ids
		}
		if seenCursor[*res.NextCursor] {
			t.Fatalf("cursor cycle detected at page %d", page)
		}
		seenCursor[*res.NextCursor] = true
		cursor = *res.NextCursor
	}
	t.Fatal("too many bookmark pages")
	return nil
}
