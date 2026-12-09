package tweetaction

import (
	"context"
	"errors"
	"time"

	"twitter_clone/internal/modules/tweet/countsync"
	"twitter_clone/internal/pkg/apperror"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository interface {
	React(userID, tweetID int64, isLike bool) *apperror.AppError
	RemoveReaction(userID, tweetID int64) *apperror.AppError
}

type UserActionRepository struct {
	db *pgxpool.Pool
}

func NewUserActionRepository(db *pgxpool.Pool) *UserActionRepository {
	return &UserActionRepository{db: db}
}

// interactionTxTimeout bounds a single interaction transaction. Under the
// 50-user same-tweet burst the per-tweet row lock serializes transactions;
// 10s is far above the normal few-millisecond execution while still failing
// fast on a dead database.
const interactionTxTimeout = 10 * time.Second

// React records the user's reaction (like when isLike=true, dislike when
// false) to a tweet.
//
// The operation is idempotent for the same (user, tweet, isLike) triple:
// repeating the identical request performs no relation mutation and returns
// success, exactly like the first successful call. Switching between like and
// dislike updates the single tweet_likes row (the primary key is
// (tweet_id, user_id)) and the counters are recomputed from the relation
// table in the same transaction, so like_count + dislike_count always equals
// the number of effective reaction rows and neither counter can go negative.
func (r *UserActionRepository) React(userID, tweetID int64, isLike bool) *apperror.AppError {
	return countsync.WithTransaction(context.Background(), r.db, interactionTxTimeout, "react",
		func(ctx context.Context, tx pgx.Tx) *apperror.AppError {
			// Serialize every interaction on this tweet and verify the tweet.
			if appErr := countsync.LockTweetForUpdate(ctx, tx, tweetID); appErr != nil {
				return appErr
			}

			// Lock the user's existing reaction row (if any). The tweet lock
			// already serializes same-tweet writers; this makes the state
			// transition explicit and safe against any future writer.
			var prevIsLike bool
			err := tx.QueryRow(ctx,
				`SELECT is_like FROM tweet_likes WHERE tweet_id = $1 AND user_id = $2 FOR UPDATE`,
				tweetID, userID,
			).Scan(&prevIsLike)

			switch {
			case err == nil:
				if prevIsLike != isLike {
					// Switch like <-> dislike: update the single reaction row.
					if _, execErr := tx.Exec(ctx,
						`UPDATE tweet_likes SET is_like = $3, created_at = NOW()
						 WHERE tweet_id = $1 AND user_id = $2`,
						tweetID, userID, isLike,
					); execErr != nil {
						return apperror.DB("react: update reaction", execErr)
					}
				}
				// Same state: idempotent repeat — no relation change.

			case errors.Is(err, pgx.ErrNoRows):
				// First reaction from this user. The (tweet_id, user_id)
				// primary key is the database-level guarantee against duplicate
				// rows even under concurrent retries.
				if _, execErr := tx.Exec(ctx,
					`INSERT INTO tweet_likes (tweet_id, user_id, is_like, created_at)
					 VALUES ($1, $2, $3, NOW())`,
					tweetID, userID, isLike,
				); execErr != nil {
					return apperror.DB("react: insert reaction", execErr)
				}

			default:
				return apperror.DB("react: query existing reaction", err)
			}

			// Authoritative counters: exact counts of effective records.
			return countsync.ReconcileCounts(ctx, tx, tweetID, "react")
		})
}

// RemoveReaction deletes the user's like/dislike reaction to a tweet.
//
// Cancelling a reaction is idempotent: if the user has no reaction (either
// because they never reacted or because a previous cancel already removed
// it), the call still commits successfully and the counters are
// reconciled. A failed transaction rolls back completely; a retried call
// therefore has the same effect as one successful execution.
func (r *UserActionRepository) RemoveReaction(userID, tweetID int64) *apperror.AppError {
	return countsync.WithTransaction(context.Background(), r.db, interactionTxTimeout, "remove_reaction",
		func(ctx context.Context, tx pgx.Tx) *apperror.AppError {
			if appErr := countsync.LockTweetForUpdate(ctx, tx, tweetID); appErr != nil {
				return appErr
			}

			if _, err := tx.Exec(ctx,
				`DELETE FROM tweet_likes WHERE tweet_id = $1 AND user_id = $2`,
				tweetID, userID,
			); err != nil {
				return apperror.DB("remove_reaction: delete reaction", err)
			}

			return countsync.ReconcileCounts(ctx, tx, tweetID, "remove_reaction")
		})
}
