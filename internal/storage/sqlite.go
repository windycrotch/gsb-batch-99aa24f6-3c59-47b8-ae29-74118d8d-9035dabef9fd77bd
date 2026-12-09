package storage

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"

	"keyway/internal/secret"
)

// schemaVersion is the highest migration this binary knows. It lives beside
// the schema so an upgrade can never apply a later binary's assumption to an
// older file.
const schemaVersion = 2

// schema creates every table Keyway needs. It is applied idempotently at
// open; migrations below cover columns added after the first release.
const schema = `
CREATE TABLE IF NOT EXISTS tenants(
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  redirect_uris TEXT NOT NULL DEFAULT '[]',
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS connections(
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  type TEXT NOT NULL,
  status TEXT NOT NULL,
  saml_metadata TEXT NOT NULL DEFAULT '',
  oidc_issuer TEXT NOT NULL DEFAULT '',
  oidc_client_id TEXT NOT NULL DEFAULT '',
  oidc_secret_sealed BLOB NOT NULL DEFAULT x'',
  attr_email TEXT NOT NULL DEFAULT '',
  attr_name TEXT NOT NULL DEFAULT '',
  attr_groups TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_connections_tenant ON connections(tenant_id);
CREATE TABLE IF NOT EXISTS auth_requests(
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  connection_id TEXT NOT NULL,
  protocol TEXT NOT NULL,
  state TEXT NOT NULL,
  app_state TEXT NOT NULL DEFAULT '',
  nonce TEXT NOT NULL DEFAULT '',
  saml_request_id TEXT NOT NULL DEFAULT '',
  redirect_uri TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_auth_requests_state ON auth_requests(state);
CREATE TABLE IF NOT EXISTS auth_codes(
  code TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  connection_id TEXT NOT NULL DEFAULT '',
  identity_json TEXT NOT NULL,
  redirect_uri TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
`

// flowIndexes indexes the flow tables by connection. Disable/delete sweeps
// filter on connection_id, and without an index a large auth_requests table
// would turn every lifecycle change into a full scan.
const flowIndexes = `
CREATE INDEX IF NOT EXISTS idx_auth_requests_connection ON auth_requests(connection_id);
CREATE INDEX IF NOT EXISTS idx_auth_codes_connection ON auth_codes(connection_id);
`

// SQLiteStore persists Keyway records in a single SQLite file.
//
// WHY this struct exists: self-hosters get zero-infrastructure storage —
// one file, no server — behind the same Storage interface Postgres will
// implement later. The secret box is required, never optional, so sealed
// OIDC secrets cannot degrade to plaintext by misconfiguration.
type SQLiteStore struct {
	db  *sql.DB
	box *secret.Box
}

// NewSQLiteStore opens (creating if needed) the database file and applies
// the schema. A nil secret box fails fast: storing connections without
// encryption is a misconfiguration, not a supported mode.
func NewSQLiteStore(path string, box *secret.Box) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("storage: open sqlite: empty database path")
	}
	if box == nil {
		return nil, fmt.Errorf("storage: open sqlite: secret box is required")
	}
	// synchronous=NORMAL is the standard companion of WAL: commits stay
	// durable across process crashes, and only the last few committed
	// transactions can roll back after a power loss. The default (FULL)
	// fsyncs on every commit, which made a single /token exchange cost
	// hundreds of milliseconds on ordinary disks — far outside the flow's
	// latency budget — for login state (pending logins, 60s codes) that is
	// ephemeral and re-runnable anyway.
	dsn := "file:" + path + "?_pragma=busy_timeout%3d5000&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	if err := migrate(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: open sqlite: %w", err)
	}
	return &SQLiteStore{db: db, box: box}, nil
}

// migrate brings the schema up to schemaVersion. Each step is idempotent so
// restarting a half-upgraded server converges instead of double-applying.
//
// WHY user_version instead of a table of applied migrations: this project has
// one linear schema history and no branches, so SQLite's own header counter
// is enough; a migration table would be machinery with no consumer.
func migrate(db *sql.DB) error {
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return fmt.Errorf("apply schema: read version: %w", err)
	}
	if version >= schemaVersion {
		// Already current: still ensure the base schema survives a
		// restore-without-header or a hand-created empty file.
		if _, err := db.Exec(schema + flowIndexes); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
		return nil
	}
	if _, err := db.Exec(schema); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	if version < 2 {
		// Add connection_id to auth_codes. SQLite has no ADD COLUMN
		// IF NOT EXISTS, so check the table info first; a re-run
		// after a crash mid-migration must not fail.
		has, err := hasColumn(db, "auth_codes", "connection_id")
		if err != nil {
			return fmt.Errorf("migrate v2: %w", err)
		}
		if !has {
			// The default keeps pre-upgrade rows valid: their
			// connection is unknown, and a sweep by connection will
			// simply never match them. They still expire normally.
			if _, err := db.Exec(`ALTER TABLE auth_codes ADD COLUMN connection_id TEXT NOT NULL DEFAULT ''`); err != nil {
				return fmt.Errorf("migrate v2: add connection_id: %w", err)
			}
		}
	}
	if _, err := db.Exec(flowIndexes); err != nil {
		return fmt.Errorf("migrate: indexes: %w", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
		return fmt.Errorf("migrate: record version: %w", err)
	}
	return nil
}

// hasColumn reports whether table already carries column. Used by migrations
// that SQLite cannot express idempotently in one statement.
func hasColumn(db *sql.DB, table, column string) (bool, error) {
	rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// Close releases the database file.
func (s *SQLiteStore) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("storage: close sqlite: %w", err)
	}
	return nil
}
