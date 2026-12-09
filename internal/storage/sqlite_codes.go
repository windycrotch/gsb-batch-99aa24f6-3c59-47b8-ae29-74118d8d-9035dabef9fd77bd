package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
)

// IssueCode stores one single-use code carrying its verified Identity.
//
// When the code names a pending login (AuthRequestID), issuance is atomic
// with that login's retirement and with the connection's current state:
// exactly one finish can win, and a finish that raced a disable/delete
// mints nothing. Codes with no pending login (direct storage use, tests) are
// inserted without those two checks, but redemption still re-checks the
// connection, so they can never outlive a disable either.
func (s *SQLiteStore) IssueCode(ctx context.Context, c flow.AuthCode) error {
	identityJSON, err := json.Marshal(c.Identity)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	if c.AuthRequestID == "" {
		_, err = s.db.ExecContext(ctx,
			`INSERT INTO auth_codes(code, tenant_id, connection_id, identity_json, redirect_uri, expires_at, created_at)
			 VALUES(?, ?, ?, ?, ?, ?, ?)`,
			c.Code, c.TenantID, c.ConnectionID, string(identityJSON), c.RedirectURI,
			c.ExpiresAt.Unix(), c.CreatedAt.Unix())
		if err != nil {
			return fmt.Errorf("storage: issue code: %w", err)
		}
		return nil
	}
	return s.issueForPendingLogin(ctx, c, string(identityJSON))
}

// issueForPendingLogin commits two things in one transaction: it inserts the
// code and then retires the pending login it came from. Doing both in one
// transaction is what closes the concurrency hole: a concurrent disable/
// delete sweeps the pending login in its own transaction, so whichever
// commits first decides the outcome. If the disable commits first the login
// is gone and issuing fails; if issuance commits first the disable's sweep
// removes the just-inserted code. A disable that already returned success
// therefore can never be followed by a live code from that login.
func (s *SQLiteStore) issueForPendingLogin(ctx context.Context, c flow.AuthCode, identityJSON string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var active int
	err = tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM connections WHERE id = ? AND status = ?`,
		c.ConnectionID, string(connection.ConnectionStatusActive)).Scan(&active)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	if active == 0 {
		return flow.ErrNotFound
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO auth_codes(code, tenant_id, connection_id, identity_json, redirect_uri, expires_at, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?)`,
		c.Code, c.TenantID, c.ConnectionID, identityJSON, c.RedirectURI,
		c.ExpiresAt.Unix(), c.CreatedAt.Unix()); err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	result, err := tx.ExecContext(ctx,
		`DELETE FROM auth_requests WHERE id = ? AND connection_id = ?`, c.AuthRequestID, c.ConnectionID)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	if affected == 0 {
		// The login was already retired (another finish, or a lifecycle
		// sweep). Rolling back drops the code we just inserted, so one login
		// still yields at most one code and none after a disable.
		return flow.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	return nil
}

// ConsumeCode atomically redeems one code: a single DELETE with a RETURNING
// clause enforces exactly-once redemption, the expiry window, and the
// connection's continued active state in one statement, correct at any pool
// size. Unknown, expired, already-consumed, and disabled/deleted-connection
// codes all report ErrNotFound, revealing nothing about which case applied.
func (s *SQLiteStore) ConsumeCode(ctx context.Context, code string, nowUnix int64) (flow.AuthCode, error) {
	var c flow.AuthCode
	var identityJSON string
	var expires, created int64
	err := s.db.QueryRowContext(ctx,
		`DELETE FROM auth_codes
		 WHERE code = ? AND expires_at > ?
		   AND EXISTS (SELECT 1 FROM connections WHERE id = auth_codes.connection_id
		               AND status = ?)
		 RETURNING code, tenant_id, connection_id, identity_json, redirect_uri, expires_at, created_at`,
		code, nowUnix, string(connection.ConnectionStatusActive)).
		Scan(&c.Code, &c.TenantID, &c.ConnectionID, &identityJSON, &c.RedirectURI, &expires, &created)
	if err == sql.ErrNoRows {
		return flow.AuthCode{}, flow.ErrNotFound
	}
	if err != nil {
		return flow.AuthCode{}, fmt.Errorf("storage: consume code: %w", err)
	}
	if err := json.Unmarshal([]byte(identityJSON), &c.Identity); err != nil {
		return flow.AuthCode{}, fmt.Errorf("storage: consume code: %w", err)
	}
	c.ExpiresAt = time.Unix(expires, 0).UTC()
	c.CreatedAt = time.Unix(created, 0).UTC()
	return c, nil
}
