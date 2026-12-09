package repository

import (
	"errors"

	"github.com/lib/pq"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"strconv"
	"time"
)

// ErrMatchNotAvailable is returned when a proposed pairing can no longer be
// completed: one (or both) of the matchmaking requests was cancelled, or they
// were already matched by another scanner. It is a benign, expected outcome
// under concurrency — the surviving requests stay queued and are retried on
// the next scan.
var ErrMatchNotAvailable = errors.New("matchmake: one or both requests are no longer queued")

// LockTimeout is how long a scan waits for row locks held by a concurrent
// scan before giving up on a candidate pair instead of queueing behind it.
const LockTimeout = 3 * time.Second

func (r *Repository) GetMatchmakingRequests() ([]models.MatchmakingRequest, error) {
	rows, err := r.q().Query("SELECT id, user_id, rank, rank_delta, created_at, updated_at FROM matchmake_requests")
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	requests := make([]models.MatchmakingRequest, 0)
	for rows.Next() {
		var request models.MatchmakingRequest
		err := rows.Scan(&request.Id, &request.User.Id, &request.Rank, &request.Delta, &request.CreatedAt, &request.UpdatedAt)
		if err != nil {
			return nil, err
		}

		requests = append(requests, request)
	}

	return requests, nil
}

func (r *Repository) GetMatchmakingRequestsForUser(user models.User) ([]models.MatchmakingRequest, error) {
	rows, err := r.q().Query("SELECT id, user_id, rank, rank_delta, created_at, updated_at FROM matchmake_requests WHERE user_id = $1", user.Id)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	requests := make([]models.MatchmakingRequest, 0)
	for rows.Next() {
		var request models.MatchmakingRequest
		err := rows.Scan(&request.Id, &request.User.Id, &request.Rank, &request.Delta, &request.CreatedAt, &request.UpdatedAt)
		if err != nil {
			return nil, err
		}

		requests = append(requests, request)
	}

	return requests, nil
}

func (r *Repository) CreateMatchmakingRequest(user models.User, delta int) (*models.MatchmakingRequest, error) {
	now := time.Now().UTC()
	ts := pq.FormatTimestamp(now)

	// TODO(eac): add real ranks and queues
	row := r.q().QueryRowx("INSERT INTO matchmake_requests (queue, user_id, rank, rank_delta, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id", "FIXME", user.Id, 10, delta, ts, ts)
	var id int64
	err := row.Scan(&id)
	if err != nil {
		return nil, err
	}

	return &models.MatchmakingRequest{
		NodeFields: models.NodeFields{
			Id:        strconv.FormatInt(id, 10),
			CreatedAt: now,
		},
		User:  user,
		Delta: delta,
		Rank:  10,
		Queue: "FIXME",
	}, nil

}

func (r *Repository) DeleteMatchmakingRequest(request models.MatchmakingRequest) error {
	_, err := r.q().Exec("DELETE FROM matchmake_requests WHERE id = $1", request.Id)
	return err
}

// Matchmake atomically turns two queued matchmaking requests into one game.
//
// It is the single source of truth for the "paired" state transition and it
// is safe to call concurrently from several scanner goroutines or service
// instances. Everything that must take effect together runs in one
// transaction:
//
//  1. Both request rows are locked (SELECT ... FOR UPDATE) so a concurrent
//     scan blocks on, rather than duplicates, the same pairing. If either row
//     is gone (the player cancelled, or another scan won the race) the
//     transaction returns ErrMatchNotAvailable and changes nothing.
//  2. The game and its two player edges are inserted.
//  3. Both requests are deleted.
//  4. Two pg_notify events are enquered; because NOTIFY inside a transaction
//     is only delivered at COMMIT, a subscriber can never receive a
//     "matched" event for a game whose transaction later rolls back, and a
//     cancelled player can never be notified (their row had to still exist
//     for the transaction to commit).
//
// Any failure rolls the whole transaction back: no orphan game, both requests
// remain queued and matchable, no notifications.
func (r *Repository) Matchmake(a, b models.MatchmakingRequest) (game *models.Game, err error) {
	err = r.WithTx(func(tx *Repository) error {
		// Bound lock waits so one stuck pairing cannot freeze the scan
		// indefinitely when many scanners race on the same rows. The value
		// is an internal duration constant, never user input, so inlining it
		// is injection-safe (SET does not accept bind parameters).
		if _, lerr := tx.tx.Exec("SET LOCAL lock_timeout = '" + LockTimeout.String() + "'"); lerr != nil {
			return lerr
		}

		rows, lerr := tx.tx.Query(
			"SELECT id, user_id FROM matchmake_requests WHERE id IN ($1, $2) ORDER BY id FOR UPDATE",
			a.Id, b.Id,
		)
		if lerr != nil {
			return lerr
		}

		locked := make(map[string]string, 2)
		for rows.Next() {
			var id, userID string
			if scanErr := rows.Scan(&id, &userID); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			locked[id] = userID
		}
		if closeErr := rows.Close(); closeErr != nil {
			return closeErr
		}

		// Both rows must still exist and still belong to the expected users.
		// Missing/changed rows mean cancellation or a duplicate delivery.
		if len(locked) != 2 || locked[a.Id] != a.User.Id || locked[b.Id] != b.User.Id {
			return ErrMatchNotAvailable
		}

		users := []models.User{
			{NodeFields: models.NodeFields{Id: a.User.Id}},
			{NodeFields: models.NodeFields{Id: b.User.Id}},
		}

		g, cerr := tx.CreateGame(models.GameTypeStandard, 19, models.GameStateNegotiation, users)
		if cerr != nil {
			return cerr
		}

		if derr := tx.DeleteMatchmakingRequest(a); derr != nil {
			return derr
		}
		if derr := tx.DeleteMatchmakingRequest(b); derr != nil {
			return derr
		}

		payload := map[string]interface{}{"game": g.Id}
		if perr := tx.Publish(pubsub.TopicCategoryMatchmakeRequests, pubsub.Event{Subject: a.User.Id, Event: "matched", Payload: payload}); perr != nil {
			return perr
		}
		if perr := tx.Publish(pubsub.TopicCategoryMatchmakeRequests, pubsub.Event{Subject: b.User.Id, Event: "matched", Payload: payload}); perr != nil {
			return perr
		}

		game = g
		return nil
	})

	return game, err
}

// IsLockNotAvailable reports whether err is a Postgres lock_timeout /
// deadlock failure, i.e. a pairing lost a concurrency race and should be
// retried on a later scan rather than treated as a hard outage.
func IsLockNotAvailable(err error) bool {
	if err == nil {
		return false
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		// 55P03 = lock_not_available (lock_timeout), 40P01 = deadlock_detected
		return pqErr.Code == "55P03" || pqErr.Code == "40P01"
	}
	return false
}
