package tweetbookmark

import (
	"context"
	"time"

	"twitter_clone/internal/modules/tweet/countsync"
	tweetdtos "twitter_clone/internal/modules/tweet/dto"
	"twitter_clone/internal/pkg/apperror"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository interface {
	AddBookmark(userID, tweetID int64) *apperror.AppError
	RemoveBookmark(userID, tweetID int64) *apperror.AppError
	ListBookmarks(userID int64, limit int, afterCreatedAt *time.Time, afterTweetID *int64) ([]tweetdtos.BookmarkTweet, *time.Time, *int64, *apperror.AppError)
}

type BookmarkRepository struct {
	db *pgxpool.Pool
}

func NewBookMarkRepository(db *pgxpool.Pool) *BookmarkRepository {
	return &BookmarkRepository{db: db}
}

const bookmarkTxTimeout = 10 * time.Second

// AddBookmark creates the (user, tweet) bookmark if absent. The primary key
// (user_id, tweet_id) plus ON CONFLICT DO NOTHING makes concurrent and
// repeated submissions idempotent: a duplicate never inserts a second row
// and the counter is reconciled to the exact record count in the same
// transaction, so bookmark_count can never grow on a repeated submit.
func (r *BookmarkRepository) AddBookmark(userID, tweetID int64) *apperror.AppError {
	return countsync.WithTransaction(context.Background(), r.db, bookmarkTxTimeout, "bookmark.add",
		func(ctx context.Context, tx pgx.Tx) *apperror.AppError {
			if appErr := countsync.LockTweetForUpdate(ctx, tx, tweetID); appErr != nil {
				return appErr
			}

			if _, err := tx.Exec(ctx, `
				INSERT INTO tweet_bookmarks (user_id, tweet_id)
				VALUES ($1, $2)
				ON CONFLICT (user_id, tweet_id) DO NOTHING`,
				userID, tweetID,
			); err != nil {
				return apperror.DB("bookmark.add: insert bookmark", err)
			}

			return countsync.ReconcileCounts(ctx, tx, tweetID, "bookmark.add")
		})
}

// RemoveBookmark deletes the bookmark. Deleting an absent bookmark is a
// successful idempotent no-op (repeated cancel after the first success
// returns the same business result); the counter is reconciled in the same
// transaction. Any failure rolls the whole transaction back.
func (r *BookmarkRepository) RemoveBookmark(userID, tweetID int64) *apperror.AppError {
	return countsync.WithTransaction(context.Background(), r.db, bookmarkTxTimeout, "bookmark.remove",
		func(ctx context.Context, tx pgx.Tx) *apperror.AppError {
			if appErr := countsync.LockTweetForUpdate(ctx, tx, tweetID); appErr != nil {
				return appErr
			}

			if _, err := tx.Exec(ctx,
				`DELETE FROM tweet_bookmarks WHERE user_id = $1 AND tweet_id = $2`,
				userID, tweetID,
			); err != nil {
				return apperror.DB("bookmark.remove: delete bookmark", err)
			}

			return countsync.ReconcileCounts(ctx, tx, tweetID, "bookmark.remove")
		})
}

// ListBookmarks returns one page of the user's bookmarks ordered by the
// stable total key (b.created_at DESC, b.tweet_id DESC). The optional
// after* keys are the last key of the previous page; the strict row
// comparison is a pure keyset seek, so paging is immune to OFFSET-style
// drift: rows inserted during paging sort at the newest end (already-passed
// pages) and deletions never shift the remaining keys. The composite index
// idx_tweet_bookmarks_user_time (user_id, created_at DESC, tweet_id DESC)
// supports the seek and the backward scan directly.
func (r *BookmarkRepository) ListBookmarks(userID int64, limit int, afterCreatedAt *time.Time, afterTweetID *int64) ([]tweetdtos.BookmarkTweet, *time.Time, *int64, *apperror.AppError) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Tags are aggregated in a correlated subquery over only the page rows,
	// avoiding a full GROUP BY over all of the user's bookmarks.
	const selectColumns = `
SELECT
  t.id,
  t.content,
  t.like_count,
  t.dislike_count,
  t.reply_count,
  t.bookmark_count,
  t.image_url,
  t.created_at,
  u.username,
  u.avatar_url,
  COALESCE((
      SELECT ARRAY_AGG(tg.name)
      FROM tweet_tags tt
      JOIN tags tg ON tg.id = tt.tag_id
      WHERE tt.tweet_id = t.id
  ), '{}') AS tags,
  b.created_at AS b_created_at
FROM tweet_bookmarks b
JOIN tweets t ON t.id = b.tweet_id
JOIN users  u ON u.id = t.user_id
WHERE b.user_id = $1
`

	var query string
	var args []any
	if afterCreatedAt != nil && afterTweetID != nil {
		query = selectColumns + `
  AND (b.created_at, b.tweet_id) < ($2, $3)
ORDER BY b.created_at DESC, b.tweet_id DESC
LIMIT $4`
		args = []any{userID, *afterCreatedAt, *afterTweetID, limit}
	} else {
		query = selectColumns + `
ORDER BY b.created_at DESC, b.tweet_id DESC
LIMIT $2`
		args = []any{userID, limit}
	}

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, nil, apperror.DB("bookmarks.list: query", err)
	}
	defer rows.Close()

	list := make([]tweetdtos.BookmarkTweet, 0, limit)
	var lastCreatedAt *time.Time
	var lastTweetID *int64

	for rows.Next() {
		var it tweetdtos.BookmarkTweet
		var tweetCreatedAt time.Time
		var tags []string
		var bookmarkCreatedAt time.Time

		if err := rows.Scan(
			&it.ID,
			&it.Content,
			&it.LikeCount,
			&it.DislikeCount,
			&it.ReplyCount,
			&it.BookMarkCount,
			&it.ImageURL,
			&tweetCreatedAt,
			&it.AuthorUsername,
			&it.AuthorAvatar,
			&tags,
			&bookmarkCreatedAt,
		); err != nil {
			return nil, nil, nil, apperror.DB("bookmarks.list: scan", err)
		}

		it.CreatedAt = tweetCreatedAt.Format(time.RFC3339)
		it.Tags = tags
		list = append(list, it)

		// The rows arrive in key order; the final row is the page cursor.
		lastCreatedAt = &bookmarkCreatedAt
		lastID := it.ID
		lastTweetID = &lastID
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, apperror.DB("bookmarks.list: rows", err)
	}

	return list, lastCreatedAt, lastTweetID, nil
}
