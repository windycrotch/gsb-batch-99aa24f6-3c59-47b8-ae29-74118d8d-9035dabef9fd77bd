package tenant

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// newSettlementTestDB opens a single-connection SQLite file like the production
// PoolManager does (plain path DSN, which the modernc driver accepts on
// Windows).
func newSettlementTestDB(t *testing.T) *DB {
	t.Helper()
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ledger.db") +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(on)&_pragma=synchronous(normal)"
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	if err := sqlDB.PingContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	db := &DB{DB: sqlDB}
	t.Cleanup(func() {
		ForgetSettlementSchema(db)
		_ = sqlDB.Close()
	})
	return db
}

// TestSettlementLeaseFencing proves an overtaken attempt can neither verify
// ownership nor commit its result: the newer attempt wins, and a stale
// committer gets ErrSettlementLeaseLost so its transaction rolls back.
func TestSettlementLeaseFencing(t *testing.T) {
	ctx := context.Background()
	db := newSettlementTestDB(t)
	const key = "order-1"
	lease := time.Second

	first, won, err := ClaimSettlement(ctx, db, key, lease)
	if err != nil || !won || first.Attempts != 1 {
		t.Fatalf("first claim: won=%v attempt=%d err=%v", won, first.Attempts, err)
	}

	// The first owner stops renewing (process freeze). Its lease expires and
	// a takeover claim wins as attempt 2.
	if _, err := db.ExecContext(ctx, `UPDATE "_supacraft_settlements" SET "lease_until" = 1 WHERE "key" = ?`, key); err != nil {
		t.Fatal(err)
	}
	second, won, err := ClaimSettlement(ctx, db, key, lease)
	if err != nil || !won || second.Attempts != 2 {
		t.Fatalf("takeover claim: won=%v attempt=%d err=%v", won, second.Attempts, err)
	}

	// The stale attempt's commit-time ownership check must fail.
	if err := CheckSettlementOwnership(ctx, db, key, 1); !errors.Is(err, ErrSettlementLeaseLost) {
		t.Fatalf("stale ownership check err=%v, want ErrSettlementLeaseLost", err)
	}
	if err := CheckSettlementOwnership(ctx, db, key, 2); err != nil {
		t.Fatalf("current owner ownership check failed: %v", err)
	}

	// The stale owner's ledger commit is fenced.
	staleResult := map[string]any{"charge": "stale-charge"}
	if err := CommitSettlement(ctx, db, key, 1, staleResult); !errors.Is(err, ErrSettlementLeaseLost) {
		t.Fatalf("stale commit err=%v, want ErrSettlementLeaseLost", err)
	}

	// The current owner commits successfully and its result is the one that
	// reads back as succeeded.
	winResult := map[string]any{"charge": "winning-charge"}
	if err := CommitSettlement(ctx, db, key, 2, winResult); err != nil {
		t.Fatalf("winning commit failed: %v", err)
	}
	got, found, err := ReadSettlement(ctx, db, key)
	if err != nil || !found {
		t.Fatalf("read after commit: found=%v err=%v", found, err)
	}
	if got.State != SettlementSucceeded || got.Result["charge"] != "winning-charge" {
		t.Fatalf("ledger outcome = %+v, want succeeded winning-charge", got)
	}

	// A late stale commit after success is still fenced (no lenient
	// "already succeeded" write path).
	if err := CommitSettlement(ctx, db, key, 1, staleResult); !errors.Is(err, ErrSettlementLeaseLost) {
		t.Fatalf("late stale commit err=%v, want ErrSettlementLeaseLost", err)
	}

	// A succeeded key is never claimable again.
	_, won, err = ClaimSettlement(ctx, db, key, lease)
	if err != nil || won {
		t.Fatalf("claim on succeeded key: won=%v err=%v", won, err)
	}
}

// TestSettlementFailedKeyIsClaimableImmediately verifies the recovery path:
// a failed attempt releases the key and the next request takes over without
// waiting for the lease.
func TestSettlementFailedKeyIsClaimableImmediately(t *testing.T) {
	ctx := context.Background()
	db := newSettlementTestDB(t)

	_, won, err := ClaimSettlement(ctx, db, "o", 30*time.Second)
	if err != nil || !won {
		t.Fatalf("claim: won=%v err=%v", won, err)
	}
	// The attempt committed external progress (a payment key) before failing.
	if err := RecordSettlementProgress(ctx, db, "o", 1, map[string]any{"call:charge:key": "k-1"}); err != nil {
		t.Fatal(err)
	}
	if err := FailSettlement(ctx, db, "o", 1, "gateway timeout"); err != nil {
		t.Fatal(err)
	}
	next, won, err := ClaimSettlement(ctx, db, "o", 30*time.Second)
	if err != nil || !won || next.Attempts != 2 {
		t.Fatalf("retry claim after failure: won=%v attempt=%d err=%v", won, next.Attempts, err)
	}
	if next.Progress["call:charge:key"] != "k-1" {
		t.Fatalf("progress from the failed attempt must be carried into the takeover: %#v", next.Progress)
	}
}
