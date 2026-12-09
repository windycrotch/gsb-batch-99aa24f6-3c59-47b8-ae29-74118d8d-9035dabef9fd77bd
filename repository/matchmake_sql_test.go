package repository

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/tengen-io/server/models"
	"github.com/tengen-io/server/pubsub"
	"time"
)

// newMockRepo wires a Repository to a sqlmock handle so the exact SQL and
// transaction/rollback behaviour of Matchmake can be asserted without a live
// Postgres.
func newMockRepo(t *testing.T) (*Repository, sqlmock.Sqlmock, *sql.DB) {
	t.Helper()
	sqlDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("sqlmock: %s", err)
	}
	// Matchmake uses driver placeholders ($1 ...); sqlmock passes them
	// through, and NewDb may dialect-shape queries via Rebind which is a
	// no-op for the postgres driver name.
	sqlxDB := sqlx.NewDb(sqlDB, "postgres")
	repo := NewRepository(sqlxDB, pubsub.NewDbPubSub("postgres://unused"))
	return repo, mock, sqlDB
}

func mmReq(id, user string) models.MatchmakingRequest {
	return models.MatchmakingRequest{
		NodeFields: models.NodeFields{Id: id},
		User:       models.User{NodeFields: models.NodeFields{Id: user}},
		Rank:       10,
		Delta:      5,
	}
}

// expectLockAndBothRows sets up the FOR UPDATE expectation returning both
// request rows, in id order (the query orders by id).
func expectLockAndBothRows(mock sqlmock.Sqlmock) {
	lockRows := sqlmock.NewRows([]string{"id", "user_id"}).
		AddRow("10", "100").
		AddRow("20", "200")
	mock.ExpectBegin()
	mock.ExpectExec(`SET LOCAL lock_timeout`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`SELECT id, user_id FROM matchmake_requests WHERE id IN .* FOR UPDATE`).
		WithArgs("10", "20").
		WillReturnRows(lockRows)
}

// expectGameAndNotifications expects game creation, two edges, two deletes
// and two pg_notify calls, then a commit.
func expectGameAndNotifications(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(`INSERT INTO games .* RETURNING`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "type", "state", "board_size"}).
			// pq delivers text/enum columns as []byte, which GameType.Scan
			// and GameState.Scan require.
			AddRow("99", []byte("STANDARD"), []byte("NEGOTIATION"), 19))
	mock.ExpectPrepare(`INSERT INTO game_user`)
	mock.ExpectExec(`INSERT INTO game_user`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`INSERT INTO game_user`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM matchmake_requests WHERE id = \$1`).
		WithArgs("10").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM matchmake_requests WHERE id = \$1`).
		WithArgs("20").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`SELECT pg_notify`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`SELECT pg_notify`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
}

// TestMatchmakeCommitsAtomicSequence verifies the happy path: lock rows,
// create the game, delete both requests, notify both players, commit — and
// that the returned game id is propagated.
func TestMatchmakeCommitsAtomicSequence(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	expectLockAndBothRows(mock)
	expectGameAndNotifications(mock)

	game, err := repo.Matchmake(mmReq("10", "100"), mmReq("20", "200"))
	if err != nil {
		t.Fatalf("Matchmake returned error: %s", err)
	}
	if game == nil || game.Id != "99" {
		t.Fatalf("unexpected game: %+v", game)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestMatchmakeCancelledRollsBack proves that when one request row is gone
// (player cancelled or another scan won), no game is created, nothing is
// deleted, and the transaction rolls back — no orphan game, requests stay
// matchable.
func TestMatchmakeCancelledRollsBack(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	mock.ExpectBegin()
	mock.ExpectExec(`SET LOCAL lock_timeout`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	// Only one of the two rows still exists.
	mock.ExpectQuery(`FOR UPDATE`).
		WithArgs("10", "20").
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id"}).AddRow("10", "100"))
	mock.ExpectRollback()

	game, err := repo.Matchmake(mmReq("10", "100"), mmReq("20", "200"))
	if !errors.Is(err, ErrMatchNotAvailable) {
		t.Fatalf("expected ErrMatchNotAvailable, got game=%v err=%v", game, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestMatchmakeWrongUserRollsBack covers the duplicate-delivery case where a
// request id exists but now belongs to a different user.
func TestMatchmakeWrongUserRollsBack(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	mock.ExpectBegin()
	mock.ExpectExec(`SET LOCAL lock_timeout`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`FOR UPDATE`).
		WithArgs("10", "20").
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id"}).
			AddRow("10", "100").
			AddRow("20", "999")) // expected 200, got 999
	mock.ExpectRollback()

	_, err := repo.Matchmake(mmReq("10", "100"), mmReq("20", "200"))
	if !errors.Is(err, ErrMatchNotAvailable) {
		t.Fatalf("expected ErrMatchNotAvailable, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestMatchmakeGameInsertFailureRollsBack ensures a failure mid-sequence
// rolls everything back: the game insert failing must not delete requests or
// send notifications.
func TestMatchmakeGameInsertFailureRollsBack(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	mock.ExpectBegin()
	mock.ExpectExec(`SET LOCAL lock_timeout`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`FOR UPDATE`).
		WithArgs("10", "20").
		WillReturnRows(sqlmock.NewRows([]string{"id", "user_id"}).
			AddRow("10", "100").AddRow("20", "200"))
	mock.ExpectQuery(`INSERT INTO games`).
		WillReturnError(errors.New("simulated game insert failure"))
	mock.ExpectRollback()

	game, err := repo.Matchmake(mmReq("10", "100"), mmReq("20", "200"))
	if err == nil {
		t.Fatalf("expected error, got game %+v", game)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestWithTxRollsBackOnBodyError checks the generic transaction wrapper
// actually issues a rollback when the body fails.
func TestWithTxRollsBackOnBodyError(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	bodyErr := errors.New("boom")
	mock.ExpectBegin()
	mock.ExpectRollback()

	err := repo.WithTx(func(tx *Repository) error {
		return bodyErr
	})
	if !errors.Is(err, bodyErr) {
		t.Fatalf("expected body error to propagate, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestQueriesUseActiveTransaction confirms a read issued inside WithTx runs
// on the transaction handle (same Begin/Commit pair), not a pooled
// connection — the bug that previously self-deadlocked Matchmake.
func TestQueriesUseActiveTransaction(t *testing.T) {
	repo, mock, sqlDB := newMockRepo(t)
	defer sqlDB.Close()

	mock.ExpectBegin()
	mock.ExpectQuery(`FROM matchmake_requests$`).
		WillReturnRows(sqlmock.NewRows(
			[]string{"id", "user_id", "rank", "rank_delta", "created_at", "updated_at"}).
			AddRow("10", "100", 5, 3, time.Now(), time.Now()))
	mock.ExpectCommit()

	err := repo.WithTx(func(tx *Repository) error {
		reqs, qerr := tx.GetMatchmakingRequests()
		if qerr != nil {
			return qerr
		}
		if len(reqs) != 1 || reqs[0].Id != "10" {
			t.Fatalf("unexpected requests: %+v", reqs)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithTx failed: %s", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unmet SQL expectations: %s", err)
	}
}

// TestIsLockNotAvailable sanity-checks the Postgres error-code classifier
// used to treat lock races as retries rather than outages.
func TestIsLockNotAvailable(t *testing.T) {
	if IsLockNotAvailable(nil) {
		t.Fatal("nil error should not be classified as lock error")
	}
	if IsLockNotAvailable(errors.New("some other failure")) {
		t.Fatal("generic error misclassified")
	}

	lockErr := &pq.Error{Code: "55P03"} // lock_not_available
	if !IsLockNotAvailable(lockErr) {
		t.Fatal("55P03 should be classified as a retriable lock error")
	}
	deadlockErr := &pq.Error{Code: "40P01"} // deadlock_detected
	if !IsLockNotAvailable(deadlockErr) {
		t.Fatal("40P01 should be classified as a retriable lock error")
	}
	other := &pq.Error{Code: "23505"} // unique_violation
	if IsLockNotAvailable(other) {
		t.Fatal("unique violation must not be treated as a lock error")
	}
}
