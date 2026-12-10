package ipam

import (
	"context"
	dbsql "database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// pgUndefinedTable is the PostgreSQL (and CockroachDB) SQLSTATE code
// 42P01 "undefined_table", returned when a query targets a namespace table
// that was dropped by a completed deletion.
const pgUndefinedTable = "42P01"

// namespaceMissingError maps a storage error caused by a namespace table no
// longer existing to ErrNamespaceDoesNotExist. This guarantees that after a
// namespace was deleted, every operation against it is reported as not found
// even when the in-memory cache of this process is stale.
func namespaceMissingError(err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && string(pqErr.Code) == pgUndefinedTable {
		return fmt.Errorf("%w: %s", ErrNamespaceDoesNotExist, err.Error())
	}
	return err
}

type sql struct {
	db          *sqlx.DB
	maxIdLength int
	tables      sync.Map
}

func createTableSQL(namespace string) string {
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
	cidr   text PRIMARY KEY NOT NULL,
	prefix JSONB
);
CREATE INDEX IF NOT EXISTS prefix_idx ON %s USING GIN(prefix);
`, getTableName(namespace), getTableName(namespace))
}

func getTableName(namespace string) string {
	if namespace == defaultNamespace {
		return "prefixes"
	}
	return fmt.Sprintf("\"prefixes_%s\"", namespace)
}

func (s *sql) prefixExists(ctx context.Context, prefix Prefix, namespace string) (*Prefix, bool) {
	p, err := s.ReadPrefix(ctx, prefix.Cidr, namespace)
	if err != nil {
		return nil, false
	}
	return &p, true
}

func (s *sql) checkNamespaceExists(ctx context.Context, namespace string) error {
	if _, ok := s.tables.Load(namespace); ok {
		return nil
	}
	// The durable namespaces registry is the source of truth. The local
	// cache is only a fast path; a miss is verified against the database so
	// that a deletion committed by another process (or a restart) is
	// observed correctly.
	var existing string
	err := s.db.GetContext(ctx, &existing, "SELECT namespace FROM namespaces WHERE namespace=$1", namespace)
	if err == nil {
		s.tables.Store(namespace, struct{}{})
		return nil
	}
	if !errors.Is(err, dbsql.ErrNoRows) {
		return fmt.Errorf("unable to check namespace %q: %w", namespace, err)
	}
	return ErrNamespaceDoesNotExist
}

func (s *sql) CreatePrefix(ctx context.Context, prefix Prefix, namespace string) (Prefix, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return Prefix{}, err
	}
	existingPrefix, exists := s.prefixExists(ctx, prefix, namespace)
	if exists {
		return *existingPrefix, nil
	}
	prefix.version = int64(0)
	pj, err := prefix.toJSON()
	if err != nil {
		return Prefix{}, err
	}
	tx, err := s.db.Beginx()
	if err != nil {
		return Prefix{}, fmt.Errorf("unable to start transaction:%w", err)
	}
	// Defer a rollback in case anything fails.
	defer func() {
		_ = tx.Rollback()
	}()

	_, err = tx.ExecContext(ctx, "INSERT INTO "+getTableName(namespace)+"(cidr, prefix) VALUES ($1, $2)", prefix.Cidr, pj)
	if err != nil {
		return Prefix{}, namespaceMissingError(fmt.Errorf("unable to insert prefix:%w", err))
	}
	if err := tx.Commit(); err != nil {
		return Prefix{}, err
	}
	return prefix, nil
}

func (s *sql) ReadPrefix(ctx context.Context, prefix, namespace string) (Prefix, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return Prefix{}, err
	}
	var result []byte
	err := s.db.GetContext(ctx, &result, "SELECT prefix FROM "+getTableName(namespace)+" WHERE cidr=$1", prefix)
	if err != nil {
		if errors.Is(err, dbsql.ErrNoRows) {
			return Prefix{}, fmt.Errorf("%w prefix:%s not found:%s", ErrNotFound, prefix, err.Error())
		}
		return Prefix{}, namespaceMissingError(fmt.Errorf("unable to read prefix:%w", err))
	}
	return fromJSON(result)
}

func (s *sql) DeleteAllPrefixes(ctx context.Context, namespace string) error {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM "+getTableName(namespace))
	return namespaceMissingError(err)
}

// ReadAllPrefixes returns all known prefixes.
func (s *sql) ReadAllPrefixes(ctx context.Context, namespace string) (Prefixes, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return nil, err
	}
	var prefixes [][]byte
	err := s.db.SelectContext(ctx, &prefixes, "SELECT prefix FROM "+getTableName(namespace))
	if err != nil {
		return nil, namespaceMissingError(fmt.Errorf("unable to read prefixes:%w", err))
	}
	return toPrefixes(prefixes)
}

func toPrefixes(prefixes [][]byte) ([]Prefix, error) {
	result := Prefixes{}
	for _, v := range prefixes {
		pfx, err := fromJSON(v)
		if err != nil {
			return nil, err
		}
		result = append(result, pfx)
	}
	return result, nil
}

// ReadAllPrefixCidrs is cheaper that ReadAllPrefixes because it only returns the Cidrs.
func (s *sql) ReadAllPrefixCidrs(ctx context.Context, namespace string) ([]string, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return nil, err
	}
	cidrs := []string{}
	err := s.db.SelectContext(ctx, &cidrs, "SELECT cidr FROM "+getTableName(namespace))
	if err != nil {
		return nil, namespaceMissingError(fmt.Errorf("unable to read prefixes in namespace:%s :%w", namespace, err))
	}
	return cidrs, nil
}

// UpdatePrefix tries to update the prefix.
// Returns OptimisticLockError if it does not succeed due to a concurrent update.
func (s *sql) UpdatePrefix(ctx context.Context, prefix Prefix, namespace string) (Prefix, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return Prefix{}, err
	}
	oldVersion := prefix.version
	prefix.version = oldVersion + 1
	pn, err := prefix.toJSON()
	if err != nil {
		return Prefix{}, err
	}
	tx, err := s.db.Beginx()
	if err != nil {
		return Prefix{}, fmt.Errorf("unable to start transaction:%w", err)
	}
	// Defer a rollback in case anything fails.
	defer func() {
		_ = tx.Rollback()
	}()

	result, err := tx.ExecContext(ctx, "SELECT prefix FROM "+getTableName(namespace)+" WHERE cidr=$1 AND prefix->>'Version'=$2 FOR UPDATE", prefix.Cidr, oldVersion)
	if err != nil {
		return Prefix{}, namespaceMissingError(fmt.Errorf("%w: unable to select for update prefix:%s", ErrOptimisticLockError, prefix.Cidr))
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return Prefix{}, err
	}
	if rows == 0 {
		// Rollback, but ignore error, if rollback is omitted, the row lock created by SELECT FOR UPDATE will not get released.
		_ = tx.Rollback()
		return Prefix{}, fmt.Errorf("%w: select for update did not effect any row", ErrOptimisticLockError)
	}
	result, err = tx.ExecContext(ctx, "UPDATE "+getTableName(namespace)+" SET prefix=$1 WHERE cidr=$2 AND prefix->>'Version'=$3", pn, prefix.Cidr, oldVersion)
	if err != nil {
		return Prefix{}, namespaceMissingError(fmt.Errorf("%w: unable to update prefix:%s", ErrOptimisticLockError, prefix.Cidr))
	}
	rows, err = result.RowsAffected()
	if err != nil {
		return Prefix{}, err
	}
	if rows == 0 {
		// Rollback, but ignore error, if rollback is omitted, the row lock created by SELECT FOR UPDATE will not get released.
		_ = tx.Rollback()
		return Prefix{}, fmt.Errorf("%w: updatePrefix did not effect any row", ErrOptimisticLockError)
	}
	if err := tx.Commit(); err != nil {
		return Prefix{}, err
	}
	return prefix, nil
}

func (s *sql) DeletePrefix(ctx context.Context, prefix Prefix, namespace string) (Prefix, error) {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return Prefix{}, err
	}
	tx, err := s.db.Beginx()
	if err != nil {
		return Prefix{}, fmt.Errorf("unable to start transaction: %w", err)
	}
	// Defer a rollback in case anything fails.
	defer func() {
		_ = tx.Rollback()
	}()

	_, err = tx.ExecContext(ctx, "DELETE from "+getTableName(namespace)+" WHERE cidr=$1", prefix.Cidr)
	if err != nil {
		return Prefix{}, namespaceMissingError(fmt.Errorf("unable delete prefix: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return Prefix{}, err
	}
	return prefix, nil
}
func (s *sql) Name() string {
	return "postgres"
}

func (s *sql) CreateNamespace(ctx context.Context, namespace string) error {
	if len(namespace) > s.maxIdLength {
		return ErrNameTooLong
	}
	// Reconcile against the database instead of trusting the local cache:
	// another process may have deleted the namespace, in which case both the
	// registry row and the table have to be recreated. All statements are
	// idempotent so an existing namespace is a no-op success.
	tx, err := s.db.Beginx()
	if err != nil {
		return fmt.Errorf("unable to start transaction: %w", err)
	}
	// Defer a rollback in case anything fails.
	defer func() {
		_ = tx.Rollback()
	}()

	if _, err := tx.ExecContext(ctx, createTableSQL(namespace)); err != nil {
		return fmt.Errorf("unable to create table: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO namespaces (namespace) VALUES ($1) ON CONFLICT DO NOTHING", namespace); err != nil {
		return fmt.Errorf("unable to register namespace: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.tables.Store(namespace, struct{}{})
	return nil
}

// ListNamespaces returns the namespaces registered in the durable registry.
// The registry is the source of truth, so a namespace whose table was dropped
// (or whose deletion committed) never reappears after a restart.
func (s *sql) ListNamespaces(ctx context.Context) ([]string, error) {
	var result []string
	if err := s.db.SelectContext(ctx, &result, "SELECT namespace FROM namespaces ORDER BY namespace"); err != nil {
		return nil, fmt.Errorf("unable to get namespaces: %w", err)
	}
	for _, namespace := range result {
		s.tables.Store(namespace, struct{}{})
	}
	return result, nil
}

// DeleteNamespace removes the namespace registry row and its prefix table in
// a single transaction. The registry row is deleted first and its affected-row
// count decides existence: a missing row yields ErrNamespaceDoesNotExist so
// repeated deletes are stable. If the DROP or commit fails the transaction is
// rolled back, leaving the namespace, its table and every allocated record
// exactly as before.
func (s *sql) DeleteNamespace(ctx context.Context, namespace string) error {
	if err := s.checkNamespaceExists(ctx, namespace); err != nil {
		return err
	}
	tx, err := s.db.Beginx()
	if err != nil {
		return fmt.Errorf("unable to start transaction: %w", err)
	}
	// Defer a rollback in case anything fails.
	defer func() {
		_ = tx.Rollback()
	}()

	result, err := tx.ExecContext(ctx, "DELETE FROM namespaces WHERE namespace=$1", namespace)
	if err != nil {
		return fmt.Errorf("unable to delete namespace %q registry entry: %w", namespace, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		_ = tx.Rollback()
		s.tables.Delete(namespace)
		return ErrNamespaceDoesNotExist
	}
	if _, err := tx.ExecContext(ctx, "DROP TABLE "+getTableName(namespace)); err != nil {
		return namespaceMissingError(fmt.Errorf("unable to delete namespace %q table: %w", namespace, err))
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.tables.Delete(namespace)
	return nil
}
