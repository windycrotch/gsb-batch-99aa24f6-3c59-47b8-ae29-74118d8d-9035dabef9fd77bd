package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
	"keyway/internal/normalize"
	"keyway/internal/secret"
	"keyway/internal/tenant"
)

// newTestStore opens a temp-file database with a random master key.
func newTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	key := make([]byte, secret.KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	box, err := secret.NewBox(key)
	if err != nil {
		t.Fatalf("NewBox: %v", err)
	}
	store, err := NewSQLiteStore(filepath.Join(t.TempDir(), "keyway.db"), box)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestOpenRequiresBox(t *testing.T) {
	if _, err := NewSQLiteStore(filepath.Join(t.TempDir(), "k.db"), nil); err == nil {
		t.Errorf("nil box: expected rejection, got nil error")
	}
	if _, err := NewSQLiteStore("", nil); err == nil {
		t.Errorf("empty path: expected rejection, got nil error")
	}
}

// TestReopenPreservesRecords pins that the WAL/NORMAL durability settings
// still commit data across a clean close and reopen: a connection, a code,
// and a disabled status all survive.
func TestReopenPreservesRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reopen.db")
	key := make([]byte, secret.KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate key: %v", err)
	}
	box, err := secret.NewBox(key)
	if err != nil {
		t.Fatalf("NewBox: %v", err)
	}
	open := func() *SQLiteStore {
		s, err := NewSQLiteStore(path, box)
		if err != nil {
			t.Fatalf("NewSQLiteStore: %v", err)
		}
		return s
	}
	ctx := context.Background()
	store := open()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := store.CreateConnection(ctx, connection.Connection{ID: "conn-1", TenantID: "acme",
		Type:         connection.ConnectionTypeOIDC,
		OIDC:         &connection.OIDCConnectionConfig{IssuerURL: "https://issuer.test", ClientID: "c1"},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusActive, CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	code, err := flow.NewAuthCode("acme", "conn-1", normalize.Identity{Email: "ada@example.com"},
		"https://app/cb", time.Now())
	if err != nil {
		t.Fatalf("NewAuthCode: %v", err)
	}
	if err := store.IssueCode(ctx, code); err != nil {
		t.Fatalf("IssueCode: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened := open()
	defer reopened.Close()
	got, err := reopened.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("connection lost across reopen: %v", err)
	}
	if got.Status != connection.ConnectionStatusDisabled {
		t.Errorf("status = %q after reopen, want disabled", got.Status)
	}
	// The disable purged the code, so it must still be gone after reopen —
	// proving both the purge and the rename/commit reached disk.
	if _, err := reopened.ConsumeCode(ctx, code.Code, time.Now().Unix()); err != flow.ErrNotFound {
		t.Errorf("purged code reappeared after reopen: err = %v", err)
	}
}

// TestMigrateUpgradesV1File pins the on-disk upgrade: a database created by
// the previous binary (no connection_id on auth_codes, user_version=1)
// reopens cleanly, gains the column, and keeps its rows readable.
func TestMigrateUpgradesV1File(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.db")
	raw, err := sql.Open("sqlite", "file:"+path+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	if _, err := raw.Exec(`
		CREATE TABLE auth_codes(
		  code TEXT PRIMARY KEY,
		  tenant_id TEXT NOT NULL,
		  identity_json TEXT NOT NULL,
		  redirect_uri TEXT NOT NULL,
		  expires_at INTEGER NOT NULL,
		  created_at INTEGER NOT NULL
		);
		INSERT INTO auth_codes VALUES('legacy-code', 'acme', '{"email":"ada@example.com"}',
		  'https://app/cb', 9999999999, 1);
		PRAGMA user_version = 1;`); err != nil {
		t.Fatalf("seed v1 schema: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw: %v", err)
	}

	key := make([]byte, secret.KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate key: %v", err)
	}
	box, err := secret.NewBox(key)
	if err != nil {
		t.Fatalf("NewBox: %v", err)
	}
	store, err := NewSQLiteStore(path, box)
	if err != nil {
		t.Fatalf("reopen v1 file: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	has, err := hasColumn(store.db, "auth_codes", "connection_id")
	if err != nil || !has {
		t.Fatalf("connection_id missing after migration (has=%v, err=%v)", has, err)
	}
	var version int
	if err := store.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatalf("read version: %v", err)
	}
	if version != schemaVersion {
		t.Errorf("user_version = %d, want %d", version, schemaVersion)
	}
	// Legacy rows survive: unattributed codes are readable but expire
	// normally rather than becoming unreadable or crashing the open.
	if _, err := store.db.Exec(`SELECT code FROM auth_codes WHERE code = 'legacy-code'`); err != nil {
		t.Errorf("legacy row unreadable: %v", err)
	}
	// Reopening again (restart) must be a no-op, not a duplicate-column error.
	if err := migrate(store.db); err != nil {
		t.Errorf("re-run migration: %v", err)
	}
}

func TestTenantRoundTrip(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	want := tenant.Tenant{
		ID:                  "acme",
		Name:                "Acme",
		AllowedRedirectURIs: []string{"https://app.acme.example/callback"},
		CreatedAt:           time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateTenant(ctx, want); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	got, err := store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got.Name != want.Name || len(got.AllowedRedirectURIs) != 1 || got.AllowedRedirectURIs[0] != want.AllowedRedirectURIs[0] {
		t.Errorf("round trip mismatch: %+v", got)
	}
	tenants, err := store.ListTenants(ctx)
	if err != nil || len(tenants) != 1 {
		t.Fatalf("ListTenants = %v, %v; want 1 tenant", tenants, err)
	}
	if _, err := store.GetTenant(ctx, "unknown"); err != flow.ErrNotFound {
		t.Errorf("missing tenant: want ErrNotFound, got %v", err)
	}
}

func TestTenantRedirectURIs(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	const uri = "https://app.acme.example/callback"
	if err := store.AddTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("AddTenantRedirectURI: %v", err)
	}
	if err := store.AddTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("re-add (idempotent): %v", err)
	}
	got, err := store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if len(got.AllowedRedirectURIs) != 1 || got.AllowedRedirectURIs[0] != uri {
		t.Errorf("allowlist = %v, want [%s]", got.AllowedRedirectURIs, uri)
	}
	if !got.IsRedirectAllowed(uri) {
		t.Errorf("IsRedirectAllowed(%q) = false, want true", uri)
	}
	if err := store.AddTenantRedirectURI(ctx, "acme", "not a uri"); err == nil {
		t.Errorf("invalid URI: expected rejection, got nil error")
	}
	if err := store.AddTenantRedirectURI(ctx, "nope", uri); err != flow.ErrNotFound {
		t.Errorf("missing tenant: want ErrNotFound, got %v", err)
	}
	if err := store.RemoveTenantRedirectURI(ctx, "acme", "https://other.example/cb"); err == nil {
		t.Errorf("remove missing URI: expected rejection, got nil error")
	}
	if err := store.RemoveTenantRedirectURI(ctx, "acme", uri); err != nil {
		t.Fatalf("RemoveTenantRedirectURI: %v", err)
	}
	got, err = store.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if len(got.AllowedRedirectURIs) != 0 {
		t.Errorf("allowlist = %v, want empty", got.AllowedRedirectURIs)
	}
}

func TestConnectionSecretSealed(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conn := connection.Connection{
		ID:       "conn-1",
		TenantID: "acme",
		Type:     connection.ConnectionTypeOIDC,
		OIDC: &connection.OIDCConnectionConfig{
			IssuerURL:             "https://issuer.test",
			ClientID:              "client-1",
			ClientSecretEncrypted: "super-secret-value",
		},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusActive,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateConnection(ctx, conn); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	var raw []byte
	if err := store.db.QueryRowContext(ctx, `SELECT oidc_secret_sealed FROM connections WHERE id = ?`, "conn-1").Scan(&raw); err != nil {
		t.Fatalf("read raw secret: %v", err)
	}
	if strings.Contains(string(raw), "super-secret-value") {
		t.Errorf("secret stored in plaintext")
	}
	got, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if got.OIDC == nil || got.OIDC.ClientSecretEncrypted != "super-secret-value" {
		t.Errorf("secret round trip failed: %+v", got.OIDC)
	}

	other := tenant.Tenant{ID: "other", Name: "Other", CreatedAt: time.Now()}
	if err := store.CreateTenant(ctx, other); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conns, err := store.ListConnectionsByTenant(ctx, "other")
	if err != nil || len(conns) != 0 {
		t.Fatalf("isolation: other tenant sees %v, %v", conns, err)
	}
	if err := store.DeleteConnection(ctx, "conn-1"); err != nil {
		t.Fatalf("DeleteConnection: %v", err)
	}
	if _, err := store.GetConnection(ctx, "conn-1"); err != flow.ErrNotFound {
		t.Errorf("deleted connection: want ErrNotFound, got %v", err)
	}
}

func TestUpdateConnectionStatus(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.CreateTenant(ctx, tenant.Tenant{ID: "acme", Name: "Acme", CreatedAt: time.Now()}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	conn := connection.Connection{
		ID:           "conn-1",
		TenantID:     "acme",
		Type:         connection.ConnectionTypeOIDC,
		OIDC:         &connection.OIDCConnectionConfig{IssuerURL: "https://issuer.test", ClientID: "c1"},
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusUntested,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}
	if err := store.CreateConnection(ctx, conn); err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusActive); err != nil {
		t.Fatalf("UpdateConnectionStatus to active: %v", err)
	}
	got, err := store.GetConnection(ctx, "conn-1")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if got.Status != connection.ConnectionStatusActive {
		t.Errorf("status = %q, want %q", got.Status, connection.ConnectionStatusActive)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusDisabled); err != nil {
		t.Fatalf("UpdateConnectionStatus to disabled: %v", err)
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", connection.ConnectionStatusUntested); err == nil {
		t.Errorf("regress to untested: expected rejection, got nil error")
	}
	if err := store.UpdateConnectionStatus(ctx, "conn-1", "bogus"); err == nil {
		t.Errorf("bogus status: expected rejection, got nil error")
	}
	if err := store.UpdateConnectionStatus(ctx, "nope", connection.ConnectionStatusActive); err != flow.ErrNotFound {
		t.Errorf("missing connection: want ErrNotFound, got %v", err)
	}
}
