package storage

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
)

// SaveAuthRequest records one pending login started by /authorize.
func (s *SQLiteStore) SaveAuthRequest(ctx context.Context, r flow.AuthRequest) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO auth_requests(id, tenant_id, connection_id, protocol, state,
		 app_state, nonce, saml_request_id, redirect_uri, expires_at, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ID, r.TenantID, r.ConnectionID, string(r.Protocol), r.State,
		r.AppState, r.Nonce, r.SAMLRequestID, r.RedirectURI,
		r.ExpiresAt.Unix(), r.CreatedAt.Unix())
	if err != nil {
		return fmt.Errorf("storage: save auth request %q: %w", r.ID, err)
	}
	return nil
}

// GetAuthRequest fetches one pending login by ID.
func (s *SQLiteStore) GetAuthRequest(ctx context.Context, id string) (flow.AuthRequest, error) {
	var r flow.AuthRequest
	var protocol string
	var expires, created int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, tenant_id, connection_id, protocol, state, app_state, nonce,
		 saml_request_id, redirect_uri, expires_at, created_at
		 FROM auth_requests WHERE id = ?`, id).
		Scan(&r.ID, &r.TenantID, &r.ConnectionID, &protocol, &r.State,
			&r.AppState, &r.Nonce, &r.SAMLRequestID, &r.RedirectURI, &expires, &created)
	if err == sql.ErrNoRows {
		return flow.AuthRequest{}, flow.ErrNotFound
	}
	if err != nil {
		return flow.AuthRequest{}, fmt.Errorf("storage: get auth request %q: %w", id, err)
	}
	r.Protocol = connection.ConnectionType(protocol)
	r.ExpiresAt = time.Unix(expires, 0).UTC()
	r.CreatedAt = time.Unix(created, 0).UTC()
	return r, nil
}

// GetAuthRequestByState fetches one pending login by its opaque state value.
func (s *SQLiteStore) GetAuthRequestByState(ctx context.Context, state string) (flow.AuthRequest, error) {
	var r flow.AuthRequest
	var protocol string
	var expires, created int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, tenant_id, connection_id, protocol, state, app_state, nonce,
		 saml_request_id, redirect_uri, expires_at, created_at
		 FROM auth_requests WHERE state = ?`, state).
		Scan(&r.ID, &r.TenantID, &r.ConnectionID, &protocol, &r.State,
			&r.AppState, &r.Nonce, &r.SAMLRequestID, &r.RedirectURI, &expires, &created)
	if err == sql.ErrNoRows {
		return flow.AuthRequest{}, flow.ErrNotFound
	}
	if err != nil {
		return flow.AuthRequest{}, fmt.Errorf("storage: get auth request: %w", err)
	}
	r.Protocol = connection.ConnectionType(protocol)
	r.ExpiresAt = time.Unix(expires, 0).UTC()
	r.CreatedAt = time.Unix(created, 0).UTC()
	return r, nil
}

// DeleteAuthRequest discards one pending login.
func (s *SQLiteStore) DeleteAuthRequest(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM auth_requests WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("storage: delete auth request %q: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: delete auth request %q: %w", id, err)
	}
	if affected == 0 {
		return flow.ErrNotFound
	}
	return nil
}

// DeleteExpired removes pending logins and codes past their expiry AND
// records invalidated by connection lifecycle (their connection missing or
// no longer active), reporting how many records were removed.
//
// WHY invalidation is reclaimed here as well as in the disable/delete
// transaction: the transactional purge is the fast path, but a record can
// still be stranded by an older binary that lacked it, a crash, or a
// concurrent path. A single janitor that reclaims both expired and
// invalidated records means one call always converges to zero residue,
// regardless of how the record was orphaned.
//
// A code with an empty connection_id predates attribution (v1 rows); its
// connection is unknowable, and the v2 migration leaves such rows in place
// rather than guessing, so they are reclaimed by nothing but expiry. New
// codes always name a connection, so this only affects restored old files.
func (s *SQLiteStore) DeleteExpired(ctx context.Context, nowUnix int64) (int64, error) {
	active := string(connection.ConnectionStatusActive)
	var removed int64
	for _, query := range []string{
		`DELETE FROM auth_requests WHERE expires_at <= ?`,
		`DELETE FROM auth_codes WHERE expires_at <= ?`,
	} {
		result, err := s.db.ExecContext(ctx, query, nowUnix)
		if err != nil {
			return 0, fmt.Errorf("storage: delete expired: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("storage: delete expired: %w", err)
		}
		removed += affected
	}
	for _, query := range []string{
		`DELETE FROM auth_requests WHERE NOT EXISTS (
			SELECT 1 FROM connections c WHERE c.id = auth_requests.connection_id AND c.status = ?)`,
		`DELETE FROM auth_codes WHERE connection_id <> '' AND NOT EXISTS (
			SELECT 1 FROM connections c WHERE c.id = auth_codes.connection_id AND c.status = ?)`,
	} {
		result, err := s.db.ExecContext(ctx, query, active)
		if err != nil {
			return 0, fmt.Errorf("storage: delete expired: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("storage: delete expired: %w", err)
		}
		removed += affected
	}
	return removed, nil
}
