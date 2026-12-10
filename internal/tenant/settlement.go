package tenant

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// SettlementsDDL creates the settlement coordination ledger in a tenant
// database. There is one row per settlement key (normally an order id). The
// row is the durable, cross-request record of who is advancing the key right
// now (a lease), the external work already committed outside the database
// (idempotency keys and provider answers), and the final replayable result.
// Every request that settles the same key coordinates through this row, so a
// key is applied at most once and a retry after success replays the stored
// result instead of charging or deducting again.
var SettlementsDDL = []string{
	`CREATE TABLE IF NOT EXISTS "_supacraft_settlements" (
		"key"         TEXT PRIMARY KEY,
		"state"       TEXT NOT NULL,
		"result"      TEXT NOT NULL DEFAULT '',
		"progress"    TEXT NOT NULL DEFAULT '',
		"error"       TEXT NOT NULL DEFAULT '',
		"attempts"    INTEGER NOT NULL DEFAULT 0,
		"lease_until" INTEGER NOT NULL DEFAULT 0,
		"created_at"  INTEGER NOT NULL,
		"updated_at"  INTEGER NOT NULL
	)`,
}

// Settlement ledger states.
const (
	SettlementRunning   = "running"
	SettlementSucceeded = "succeeded"
	SettlementFailed    = "failed"
)

// ErrSettlementKey is returned when a settlement key is empty.
var ErrSettlementKey = errors.New("settlement key is required")

// ErrSettlementLeaseLost means an attempt no longer owns the key: a takeover
// replaced it (or it already reached a terminal state). A stale owner must
// roll its own commit back instead of overwriting the newer outcome.
var ErrSettlementLeaseLost = errors.New("settlement lease lost")

// Settlement is the ledger's view of one settlement key.
type Settlement struct {
	Key   string
	State string
	// Result is the replayable outcome of a succeeded settlement.
	Result map[string]any
	// Progress is what the current or last attempt already committed outside
	// the database (a payment idempotency key, the provider's answer). A
	// takeover resumes from it instead of repeating the external work.
	Progress map[string]any
	Error    string
	Attempts int
	// Claimed is true when this call won ownership of the key.
	Claimed bool
}

const settlementColumns = `"key", "state", "result", "progress", "error", "attempts"`

func scanSettlement(row interface{ Scan(...any) error }) (Settlement, error) {
	var s Settlement
	var result, progress, errText string
	if err := row.Scan(&s.Key, &s.State, &result, &progress, &errText, &s.Attempts); err != nil {
		return s, err
	}
	s.Error = errText
	if result != "" {
		if err := json.Unmarshal([]byte(result), &s.Result); err != nil {
			return s, fmt.Errorf("settlement %q result: %w", s.Key, err)
		}
	}
	if progress != "" {
		if err := json.Unmarshal([]byte(progress), &s.Progress); err != nil {
			return s, fmt.Errorf("settlement %q progress: %w", s.Key, err)
		}
	}
	return s, nil
}

// ensuredSettlements remembers which pools already have the ledger, so the
// hot path does not run DDL on every claim. A recreated database gets a new
// *DB and therefore a fresh marker.
var ensuredSettlements sync.Map

// EnsureSettlements creates the ledger table when missing. It is safe to call
// repeatedly and from tests that seed the ledger directly.
func EnsureSettlements(ctx context.Context, q Querier) error {
	return ensureSettlements(ctx, q)
}

func ensureSettlements(ctx context.Context, q Querier) error {
	if db, ok := q.(*DB); ok {
		if _, done := ensuredSettlements.Load(db); done {
			return nil
		}
	}
	for _, stmt := range SettlementsDDL {
		if _, err := q.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	if db, ok := q.(*DB); ok {
		ensuredSettlements.Store(db, struct{}{})
	}
	return nil
}

// ForgetSettlementSchema drops the "ledger exists" marker of a pool, e.g.
// after its database file was recreated underneath it or in test cleanup.
func ForgetSettlementSchema(db *DB) { ensuredSettlements.Delete(db) }

// ReadSettlement returns the ledger row of key. found is false when no row
// exists.
func ReadSettlement(ctx context.Context, q Querier, key string) (s Settlement, found bool, err error) {
	if err := ensureSettlements(ctx, q); err != nil {
		return s, false, err
	}
	row := q.QueryRow(ctx, `SELECT `+settlementColumns+` FROM "_supacraft_settlements" WHERE "key" = ?`, key)
	s, err = scanSettlement(row)
	if errors.Is(err, sql.ErrNoRows) {
		return s, false, nil
	}
	if err != nil {
		return s, false, err
	}
	return s, true, nil
}

// ClaimSettlement tries to take the lease of key for one attempt:
//
//   - a new key is claimable;
//   - a failed key is claimable at once, so a retry takes over after a known
//     failure instead of waiting for the lease;
//   - a running key is claimable only once its lease ran out, i.e. its owner
//     stopped without releasing it (crash, killed process, lost connection);
//   - a succeeded key is never claimable: callers get its stored result.
//
// The compare-and-set happens in one statement, so two requests cannot both
// win. When won is false the returned row is the live one; the caller waits
// for it, replays its result, or takes over.
func ClaimSettlement(ctx context.Context, q Querier, key string, lease time.Duration) (s Settlement, won bool, err error) {
	if key == "" {
		return s, false, ErrSettlementKey
	}
	if lease <= 0 {
		return s, false, errors.New("settlement lease must be positive")
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return s, false, err
	}
	now := time.Now().Unix()
	leaseUntil := time.Now().Add(lease).Unix()
	rows, err := q.Query(ctx, `INSERT INTO "_supacraft_settlements"
			("key", "state", "result", "progress", "error", "attempts", "lease_until", "created_at", "updated_at")
		VALUES (?, '`+SettlementRunning+`', '', '', '', 1, ?, ?, ?)
		ON CONFLICT ("key") DO UPDATE SET
			"state"       = '`+SettlementRunning+`',
			"attempts"    = "_supacraft_settlements"."attempts" + 1,
			"lease_until" = excluded."lease_until",
			"error"       = '',
			"updated_at"  = excluded."updated_at"
		WHERE "_supacraft_settlements"."state" <> '`+SettlementSucceeded+`'
		  AND ("_supacraft_settlements"."state" <> '`+SettlementRunning+`'
		       OR "_supacraft_settlements"."lease_until" <= ?)
		RETURNING `+settlementColumns,
		key, leaseUntil, now, now, now, now)
	if err != nil {
		return s, false, err
	}
	var got *Settlement
	for rows.Next() {
		c, scanErr := scanSettlement(rows)
		if scanErr != nil {
			_ = rows.Close()
			return s, false, scanErr
		}
		got = &c
	}
	// Close before any other statement: a tenant pool has a single
	// connection, so a second query while this result set is open would
	// wait for the rows to be consumed.
	if err := rows.Close(); err != nil {
		return s, false, err
	}
	if err := rows.Err(); err != nil {
		return s, false, err
	}
	if got != nil {
		got.Claimed = true
		return *got, true, nil
	}

	// Not claimable: report who holds it (or a previous result).
	cur, found, readErr := ReadSettlement(ctx, q, key)
	if readErr != nil {
		return s, false, readErr
	}
	if !found {
		// The row vanished between the upsert and the read (the database was
		// recreated); let the caller try again.
		return s, false, nil
	}
	return cur, false, nil
}

// RenewSettlementLease extends the lease of the attempt that owns key. It
// returns false when the attempt no longer holds it (a takeover happened), so
// the owner can stop working on a settlement someone else now advances.
func RenewSettlementLease(ctx context.Context, q Querier, key string, attempt int, lease time.Duration) (bool, error) {
	if key == "" || attempt <= 0 || lease <= 0 {
		return false, nil
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return false, err
	}
	res, err := q.Exec(ctx, `UPDATE "_supacraft_settlements"
		SET "lease_until" = ?, "updated_at" = ?
		WHERE "key" = ? AND "state" = ? AND "attempts" = ?`,
		time.Now().Add(lease).Unix(), time.Now().Unix(), key, SettlementRunning, attempt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// RecordSettlementProgress durably records the external work the current
// attempt already committed (idempotency keys, provider answers), so a
// takeover after a timeout, crash or disconnect resumes from it instead of
// repeating the work. It only applies while the attempt still owns the key.
func RecordSettlementProgress(ctx context.Context, q Querier, key string, attempt int, progress map[string]any) error {
	if key == "" || attempt <= 0 {
		return nil
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return err
	}
	var data []byte
	if len(progress) > 0 {
		var err error
		data, err = json.Marshal(progress)
		if err != nil {
			return fmt.Errorf("settlement %q progress: %w", key, err)
		}
	}
	res, err := q.Exec(ctx, `UPDATE "_supacraft_settlements"
		SET "progress" = ?, "updated_at" = ?
		WHERE "key" = ? AND "state" = ? AND "attempts" = ?`,
		string(data), time.Now().Unix(), key, SettlementRunning, attempt)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("settlement %q: attempt %d no longer owns the settlement", key, attempt)
	}
	return nil
}

// CheckSettlementOwnership verifies, inside the caller's commit
// transaction, that this exact attempt still owns a running key. It is the
// first statement of the commit so a lease that expired during the external
// body cannot apply stale business writes.
func CheckSettlementOwnership(ctx context.Context, q Querier, key string, attempt int) error {
	if key == "" || attempt <= 0 {
		return ErrSettlementKey
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return err
	}
	var state string
	var gotAttempts int
	err := q.QueryRow(ctx, `SELECT "state", "attempts" FROM "_supacraft_settlements" WHERE "key" = ?`, key).Scan(&state, &gotAttempts)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: key %q", ErrSettlementLeaseLost, key)
	}
	if err != nil {
		return err
	}
	if state != SettlementRunning || gotAttempts != attempt {
		return fmt.Errorf("%w: key %q attempt %d (state=%s attempts=%d)", ErrSettlementLeaseLost, key, attempt, state, gotAttempts)
	}
	return nil
}

// CommitSettlement records result as the settlement's outcome. It only
// succeeds for the attempt that owns the lease, so an attempt overtaken
// while its commit was in flight cannot overwrite a newer outcome. q may be
// a transaction: the result then exists exactly when the settlement's writes
// commit. A zero-row guard match returns ErrSettlementLeaseLost and the
// caller rolls its transaction back. Replay of an already-succeeded key
// happens at claim/read time, never inside a stale committer.
func CommitSettlement(ctx context.Context, q Querier, key string, attempt int, result map[string]any) error {
	if key == "" || attempt <= 0 {
		return ErrSettlementKey
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("settlement %q result: %w", key, err)
	}
	res, err := q.Exec(ctx, `UPDATE "_supacraft_settlements"
		SET "state" = ?, "result" = ?, "error" = '', "lease_until" = 0, "updated_at" = ?
		WHERE "key" = ? AND "state" = ? AND "attempts" = ?`,
		SettlementSucceeded, string(data), time.Now().Unix(), key, SettlementRunning, attempt)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return nil
	}
	return fmt.Errorf("%w: key %q attempt %d", ErrSettlementLeaseLost, key, attempt)
}

// FailSettlement marks the caller's attempt failed and clears its lease, so a
// retry takes over immediately instead of waiting for the lease to run out.
// Progress is kept: the external work it records (e.g. a paid charge) still
// exists and must be reused, not repeated. It is a no-op once the attempt was
// superseded.
func FailSettlement(ctx context.Context, q Querier, key string, attempt int, cause string) error {
	if key == "" || attempt <= 0 {
		return nil
	}
	if err := ensureSettlements(ctx, q); err != nil {
		return err
	}
	if len(cause) > 300 {
		cause = cause[:300]
	}
	_, err := q.Exec(ctx, `UPDATE "_supacraft_settlements"
		SET "state" = ?, "error" = ?, "lease_until" = 0, "updated_at" = ?
		WHERE "key" = ? AND "state" = ? AND "attempts" = ?`,
		SettlementFailed, cause, time.Now().Unix(), key, SettlementRunning, attempt)
	return err
}
