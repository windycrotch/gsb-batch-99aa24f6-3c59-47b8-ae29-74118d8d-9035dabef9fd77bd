// Package countsync provides the transactional primitives that keep the
// denormalized counters on tweets (like_count, dislike_count, bookmark_count)
// exactly equal to the effective rows in tweet_likes / tweet_bookmarks.
//
// Every interaction (like / dislike / remove-reaction / bookmark /
// unbookmark) acquires the lock on the target tweets row FIRST and then
// mutates the relation table and reconciles the counters in the same
// transaction. Because all paths take the same per-tweet lock, concurrent
// interactions on one tweet are serialized; the reconciliation recomputes
// the counters from the relation tables instead of applying incremental
// deltas, so a committed counter can never drift from the records.
package countsync

import (
	"context"
	"errors"
	"time"

	"twitter_clone/internal/pkg/apperror"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WithTransaction runs fn inside a single database transaction. The context
// timeout bounds the whole operation (including the wait for the per-tweet
// row lock under contention). If fn returns an *apperror.AppError the
// transaction is rolled back; any other failure also rolls back. A commit
// failure is returned as a database error and the caller may safely retry:
// every interaction is idempotent and converges to the same state.
func WithTransaction(ctx context.Context, db *pgxpool.Pool, timeout time.Duration, operation string, fn func(ctx context.Context, tx pgx.Tx) *apperror.AppError) *apperror.AppError {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	tx, err := db.Begin(ctx)
	if err != nil {
		return apperror.DB(operation+": begin transaction", err)
	}

	committed := false
	defer func() {
		if !committed {
			// Best-effort rollback. After a successful commit this is a no-op
			// (pgx returns ErrTxClosed, which is ignored here).
			_ = tx.Rollback(ctx)
		}
	}()

	if appErr := fn(ctx, tx); appErr != nil {
		return appErr
	}

	if err := tx.Commit(ctx); err != nil {
		return apperror.DB(operation+": commit transaction", err)
	}
	committed = true
	return nil
}

// LockTweetForUpdate locks the tweets row for tweetID for the duration of the
// surrounding transaction. It also verifies the tweet exists. The lock is the
// serialization point for every interaction touching the tweet.
func LockTweetForUpdate(ctx context.Context, tx pgx.Tx, tweetID int64) *apperror.AppError {
	var found bool
	err := tx.QueryRow(ctx, `SELECT TRUE FROM tweets WHERE id = $1 FOR UPDATE`, tweetID).Scan(&found)
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return apperror.NotFound("tweet not found", err)
	}
	return apperror.DB("lock tweet row for update", err)
}

// ReconcileCounts overwrites the three counters of tweetID with the exact
// counts of the effective relation rows. It must be called inside the
// transaction that mutated the relation table and after
// LockTweetForUpdate has acquired the tweet row lock.
func ReconcileCounts(ctx context.Context, tx pgx.Tx, tweetID int64, operation string) *apperror.AppError {
	const reconcileSQL = `
UPDATE tweets AS t
SET
    like_count     = (
        SELECT count(*) FROM tweet_likes l
        WHERE l.tweet_id = t.id AND l.is_like IS TRUE
    ),
    dislike_count  = (
        SELECT count(*) FROM tweet_likes l
        WHERE l.tweet_id = t.id AND l.is_like IS FALSE
    ),
    bookmark_count = (
        SELECT count(*)::int FROM tweet_bookmarks b
        WHERE b.tweet_id = t.id
    )
WHERE t.id = $1`

	if _, err := tx.Exec(ctx, reconcileSQL, tweetID); err != nil {
		return apperror.DB(operation+": reconcile tweet counts", err)
	}
	return nil
}
