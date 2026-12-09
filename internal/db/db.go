package db

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

// Dialect identifies the SQL backend in use.
type Dialect string

const (
	DialectSQLite   Dialect = "sqlite"
	DialectPostgres Dialect = "postgres"
	DialectMySQL    Dialect = "mysql"
)

const (
	StatusRunning = "RUNNING"
	StatusSuccess = "SUCCESS"
	StatusFailed  = "FAILED"
	StatusKilled  = "KILLED"
	StatusSkipped = "SKIPPED"
)

// DetectDialect determines the database backend from a file path or DSN.
func DetectDialect(dsn string) Dialect {
	trimmed := strings.TrimSpace(dsn)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "postgres://") || strings.HasPrefix(lower, "postgresql://") {
		return DialectPostgres
	}
	if strings.HasPrefix(lower, "mysql://") || strings.HasPrefix(lower, "mariadb://") ||
		strings.Contains(lower, "@tcp(") || strings.Contains(lower, "@unix(") {
		return DialectMySQL
	}
	return DialectSQLite
}

// RunRecord represents a row in the runs table.
type RunRecord struct {
	ID             string
	WorkflowName   string
	Status         string
	CreatedAt      string
	FinishedAt     sql.NullString
	DefinitionJSON sql.NullString
	ParentRunID    sql.NullString
	ParentTaskID   sql.NullString
	TriggeredBy    sql.NullString
}

const runSelectCols = `id, workflow_name, status, created_at, finished_at, definition_json, parent_run_id, parent_task_id, triggered_by`

// TaskRunRecord represents a row in the task_runs table.
type TaskRunRecord struct {
	ID          int64
	RunID       string
	TaskID      string
	Status      string
	ExitCode    sql.NullInt64
	Logs        sql.NullString
	StartedAt   string
	FinishedAt  sql.NullString
	Runtime     sql.NullString
	Image       sql.NullString
	OutputsJSON sql.NullString
}

// RunStats holds aggregate execution counts across all workflow runs.
type RunStats struct {
	Total   int
	Success int
	Failed  int
	Running int
	Killed  int
}

// Store wraps database persistence for workflow runs and task runs across SQLite, PostgreSQL, and MySQL/MariaDB.
type Store struct {
	db         *sql.DB
	dialect    Dialect
	sqlitePath string
}

// Open initializes the SQLite, PostgreSQL, or MySQL/MariaDB database, runs migrations, and returns a Store.
func Open(dsn string) (*Store, error) {
	dialect := DetectDialect(dsn)
	driverName := "sqlite"
	connStr := dsn

	switch dialect {
	case DialectPostgres:
		driverName = "pgx"
	case DialectMySQL:
		driverName = "mysql"
		normalized, err := normalizeMySQLDSN(dsn)
		if err != nil {
			return nil, fmt.Errorf("parse mysql DSN: %w", err)
		}
		connStr = normalized
	}

	sqlDB, err := sql.Open(driverName, connStr)
	if err != nil {
		return nil, fmt.Errorf("open %s database: %w", dialect, err)
	}

	if dialect == DialectSQLite {
		// Keep a single open connection so SQLite WAL and busy_timeout apply consistently.
		sqlDB.SetMaxOpenConns(1)
	} else {
		sqlDB.SetMaxOpenConns(10)
		sqlDB.SetMaxIdleConns(5)
	}

	pingCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(pingCtx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("ping %s database: %w", dialect, err)
	}

	if dialect == DialectSQLite {
		pragmas := []string{
			"PRAGMA journal_mode=WAL;",
			"PRAGMA busy_timeout=5000;",
			"PRAGMA foreign_keys=ON;",
		}
		for _, p := range pragmas {
			if _, err := sqlDB.Exec(p); err != nil {
				_ = sqlDB.Close()
				return nil, fmt.Errorf("execute %q: %w", p, err)
			}
		}
	}

	sqlitePath := ""
	if dialect == DialectSQLite && dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
		sqlitePath = dsn
	}
	store := &Store{db: sqlDB, dialect: dialect, sqlitePath: sqlitePath}
	if err := store.migrate(); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("migrate database: %w", err)
	}

	return store, nil
}

func normalizeMySQLDSN(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)

	var driverDSN string
	if strings.HasPrefix(lower, "mysql://") || strings.HasPrefix(lower, "mariadb://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return "", err
		}
		host := u.Hostname()
		if host == "" {
			host = "localhost"
		}
		port := u.Port()
		if port == "" {
			port = "3306"
		}
		cfg := mysql.NewConfig()
		cfg.Net = "tcp"
		cfg.Addr = net.JoinHostPort(host, port)
		if u.User != nil {
			cfg.User = u.User.Username()
			cfg.Passwd, _ = u.User.Password()
		}
		cfg.DBName = strings.TrimPrefix(u.Path, "/")
		driverDSN = cfg.FormatDSN()
		if u.RawQuery != "" {
			sep := "?"
			if strings.Contains(driverDSN, "?") {
				sep = "&"
			}
			driverDSN += sep + u.RawQuery
		}
	} else {
		driverDSN = trimmed
	}

	parsed, err := mysql.ParseDSN(driverDSN)
	if err != nil {
		return "", err
	}
	parsed.ClientFoundRows = true
	if parsed.Params == nil {
		parsed.Params = make(map[string]string)
	}
	if _, ok := parsed.Params["charset"]; !ok {
		parsed.Params["charset"] = "utf8mb4"
	}
	return parsed.FormatDSN(), nil
}

// Dialect returns the active SQL backend dialect.
func (s *Store) Dialect() Dialect {
	return s.dialect
}

func (s *Store) rebind(query string) string {
	if s.dialect != DialectPostgres {
		return query
	}
	return rebindPostgres(query)
}

func rebindPostgres(query string) string {
	var b strings.Builder
	b.Grow(len(query) + 8)
	paramIdx := 1
	inSingleQuote := false
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if ch == '\'' {
			inSingleQuote = !inSingleQuote
			b.WriteByte(ch)
			continue
		}
		if ch == '?' && !inSingleQuote {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(paramIdx))
			paramIdx++
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

// Close closes the underlying SQLite database connection.
func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	if s.dialect == DialectMySQL {
		return s.migrateMySQL()
	}

	idCol := "INTEGER PRIMARY KEY AUTOINCREMENT"
	exitCodeCol := "INTEGER"
	if s.dialect == DialectPostgres {
		idCol = "BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY"
		exitCodeCol = "BIGINT"
	}

	statements := []string{
		`CREATE TABLE IF NOT EXISTS runs (
	id TEXT PRIMARY KEY,
	workflow_name TEXT NOT NULL,
	status TEXT NOT NULL,
	created_at TEXT NOT NULL,
	finished_at TEXT,
	definition_json TEXT,
	parent_run_id TEXT,
	parent_task_id TEXT,
	triggered_by TEXT
)`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS task_runs (
	id %s,
	run_id TEXT NOT NULL,
	task_id TEXT NOT NULL,
	status TEXT NOT NULL,
	exit_code %s,
	logs TEXT,
	started_at TEXT NOT NULL,
	finished_at TEXT,
	runtime TEXT,
	image TEXT,
	outputs_json TEXT,
	FOREIGN KEY (run_id) REFERENCES runs(id)
)`, idCol, exitCodeCol),
		`CREATE TABLE IF NOT EXISTS users (
	id ` + idCol + `,
	username TEXT NOT NULL UNIQUE,
	password_hash TEXT NOT NULL,
	is_admin INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL
)`,
		`CREATE TABLE IF NOT EXISTS sessions (
	token TEXT PRIMARY KEY,
	username TEXT NOT NULL,
	expires_at TEXT NOT NULL,
	created_at TEXT NOT NULL
)`,
		`CREATE TABLE IF NOT EXISTS audit_logs (
	id ` + idCol + `,
	username TEXT NOT NULL,
	action TEXT NOT NULL,
	target TEXT,
	source TEXT NOT NULL,
	details TEXT,
	created_at TEXT NOT NULL
)`,
		`CREATE TABLE IF NOT EXISTS api_tokens (
	id ` + idCol + `,
	username TEXT NOT NULL,
	name TEXT NOT NULL,
	prefix TEXT NOT NULL,
	token_hash TEXT NOT NULL UNIQUE,
	scope TEXT NOT NULL DEFAULT 'run',
	last_used_at TEXT,
	created_at TEXT NOT NULL
)`,
		`CREATE TABLE IF NOT EXISTS settings (
	key_name TEXT PRIMARY KEY,
	val TEXT NOT NULL,
	updated_at TEXT NOT NULL
)`,
		`CREATE INDEX IF NOT EXISTS idx_task_runs_run_id ON task_runs(run_id)`,
		`CREATE INDEX IF NOT EXISTS idx_runs_created_at ON runs(created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_audit_logs_created_at ON audit_logs(created_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_api_tokens_username ON api_tokens(username)`,
	}

	for _, stmt := range statements {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
	}

	alterations := []struct {
		table  string
		column string
		def    string
	}{
		{"runs", "definition_json", "TEXT"},
		{"runs", "parent_run_id", "TEXT"},
		{"runs", "parent_task_id", "TEXT"},
		{"runs", "triggered_by", "TEXT"},
		{"task_runs", "runtime", "TEXT"},
		{"task_runs", "image", "TEXT"},
		{"task_runs", "outputs_json", "TEXT"},
		{"api_tokens", "scope", "TEXT NOT NULL DEFAULT 'run'"},
	}
	for _, alt := range alterations {
		if s.dialect == DialectPostgres {
			q := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s;", alt.table, alt.column, alt.def)
			if _, err := s.db.Exec(q); err != nil {
				return fmt.Errorf("add column %s.%s: %w", alt.table, alt.column, err)
			}
			continue
		}
		if err := s.ensureColumn(alt.table, alt.column, alt.def); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) migrateMySQL() error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS runs (
	id VARCHAR(128) PRIMARY KEY,
	workflow_name VARCHAR(255) NOT NULL,
	status VARCHAR(32) NOT NULL,
	created_at VARCHAR(64) NOT NULL,
	finished_at VARCHAR(64),
	definition_json LONGTEXT,
	parent_run_id VARCHAR(128),
	parent_task_id VARCHAR(255),
	triggered_by VARCHAR(128),
	INDEX idx_runs_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS task_runs (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	run_id VARCHAR(128) NOT NULL,
	task_id VARCHAR(255) NOT NULL,
	status VARCHAR(32) NOT NULL,
	exit_code BIGINT,
	logs LONGTEXT,
	started_at VARCHAR(64) NOT NULL,
	finished_at VARCHAR(64),
	runtime VARCHAR(64),
	image VARCHAR(255),
	outputs_json LONGTEXT,
	INDEX idx_task_runs_run_id (run_id),
	CONSTRAINT fk_task_runs_run_id FOREIGN KEY (run_id) REFERENCES runs(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS users (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	username VARCHAR(128) NOT NULL UNIQUE,
	password_hash VARCHAR(255) NOT NULL,
	is_admin INT NOT NULL DEFAULT 0,
	created_at VARCHAR(64) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS sessions (
	token VARCHAR(128) PRIMARY KEY,
	username VARCHAR(128) NOT NULL,
	expires_at VARCHAR(64) NOT NULL,
	created_at VARCHAR(64) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS audit_logs (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	username VARCHAR(128) NOT NULL,
	action VARCHAR(64) NOT NULL,
	target VARCHAR(255),
	source VARCHAR(32) NOT NULL,
	details LONGTEXT,
	created_at VARCHAR(64) NOT NULL,
	INDEX idx_audit_logs_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS api_tokens (
	id BIGINT AUTO_INCREMENT PRIMARY KEY,
	username VARCHAR(128) NOT NULL,
	name VARCHAR(128) NOT NULL,
	prefix VARCHAR(32) NOT NULL,
	token_hash VARCHAR(128) NOT NULL UNIQUE,
	scope VARCHAR(32) NOT NULL DEFAULT 'run',
	last_used_at VARCHAR(64),
	created_at VARCHAR(64) NOT NULL,
	INDEX idx_api_tokens_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
		`CREATE TABLE IF NOT EXISTS settings (
	key_name VARCHAR(128) PRIMARY KEY,
	val LONGTEXT NOT NULL,
	updated_at VARCHAR(64) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
	}

	for _, stmt := range statements {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("apply mysql schema: %w", err)
		}
	}

	alterations := []struct {
		table  string
		column string
		def    string
	}{
		{"runs", "definition_json", "LONGTEXT"},
		{"runs", "parent_run_id", "VARCHAR(128)"},
		{"runs", "parent_task_id", "VARCHAR(255)"},
		{"runs", "triggered_by", "VARCHAR(128)"},
		{"task_runs", "runtime", "VARCHAR(64)"},
		{"task_runs", "image", "VARCHAR(255)"},
		{"task_runs", "outputs_json", "LONGTEXT"},
		{"api_tokens", "scope", "VARCHAR(32) NOT NULL DEFAULT 'run'"},
	}
	for _, alt := range alterations {
		var cnt int
		err := s.db.QueryRow(
			`SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`,
			alt.table, alt.column,
		).Scan(&cnt)
		if err != nil {
			return fmt.Errorf("inspect mysql column %s.%s: %w", alt.table, alt.column, err)
		}
		if cnt == 0 {
			if _, err := s.db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", alt.table, alt.column, alt.def)); err != nil {
				return fmt.Errorf("add mysql column %s.%s: %w", alt.table, alt.column, err)
			}
		}
	}
	return nil
}

func (s *Store) ensureColumn(table, column, colType string) error {
	rows, err := s.db.Query(fmt.Sprintf("PRAGMA table_info(%s);", table))
	if err != nil {
		return fmt.Errorf("inspect table %q: %w", table, err)
	}
	defer rows.Close()

	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return fmt.Errorf("scan table info for %q: %w", table, err)
		}
		if name == column {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate table info for %q: %w", table, err)
	}

	if _, err := s.db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s;", table, column, colType)); err != nil {
		return fmt.Errorf("add column %s.%s: %w", table, column, err)
	}
	return nil
}

// CreateRun inserts a new workflow run in RUNNING state.
func (s *Store) CreateRun(ctx context.Context, runID, workflowName string) error {
	return s.CreateRunWithParent(ctx, runID, workflowName, "", "", "")
}

// CreateRunWithDefinition inserts a new workflow run in RUNNING state with a JSON workflow snapshot.
func (s *Store) CreateRunWithDefinition(ctx context.Context, runID, workflowName, definitionJSON string) error {
	return s.CreateRunWithParent(ctx, runID, workflowName, definitionJSON, "", "")
}

// CreateRunWithParent inserts a new workflow run with optional definition snapshot and parent link.
func (s *Store) CreateRunWithParent(ctx context.Context, runID, workflowName, definitionJSON, parentRunID, parentTaskID string) error {
	return s.CreateRunFull(ctx, runID, workflowName, definitionJSON, parentRunID, parentTaskID, "")
}

// CreateRunFull inserts a new workflow run with optional definition snapshot, parent link, and trigger actor.
func (s *Store) CreateRunFull(ctx context.Context, runID, workflowName, definitionJSON, parentRunID, parentTaskID, triggeredBy string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(
		ctx,
		s.rebind(`INSERT INTO runs (id, workflow_name, status, created_at, definition_json, parent_run_id, parent_task_id, triggered_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`),
		runID, workflowName, StatusRunning, now, nullString(definitionJSON), nullString(parentRunID), nullString(parentTaskID), nullString(triggeredBy),
	)
	if err != nil {
		return fmt.Errorf("insert run %q: %w", runID, err)
	}
	return nil
}

func nullString(v string) sql.NullString {
	if v == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: v, Valid: true}
}

// FinishRun updates the final status and completion timestamp of a workflow run.
func (s *Store) FinishRun(ctx context.Context, runID, status string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE runs SET status = ?, finished_at = ? WHERE id = ?`),
		status, now, runID,
	)
	if err != nil {
		return fmt.Errorf("update run %q: %w", runID, err)
	}
	rows, err := res.RowsAffected()
	if err == nil && rows == 0 {
		return fmt.Errorf("run %q not found", runID)
	}
	return nil
}

// FinalizeRunIfRunning transitions a run from RUNNING to the given terminal
// status. It reports whether the transition was applied. A run that already
// reached a terminal state (most importantly KILLED) is never overwritten, so a
// late success/failure write cannot resurrect a killed run.
func (s *Store) FinalizeRunIfRunning(ctx context.Context, runID, status string) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE runs SET status = ?, finished_at = ? WHERE id = ? AND status = ?`),
		status, now, runID, StatusRunning,
	)
	if err != nil {
		return false, fmt.Errorf("finalize run %q: %w", runID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("finalize run %q rows affected: %w", runID, err)
	}
	return rows > 0, nil
}

// AbortRun transitions a RUNNING run to KILLED. It is idempotent: an already
// killed run reports changed=false without error, while a run that already
// completed as SUCCESS/FAILED is left untouched. The boolean reports whether
// the abort transition actually happened.
func (s *Store) AbortRun(ctx context.Context, runID string) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE runs SET status = ?, finished_at = ? WHERE id = ? AND status = ?`),
		StatusKilled, now, runID, StatusRunning,
	)
	if err != nil {
		return false, fmt.Errorf("abort run %q: %w", runID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("abort run %q rows affected: %w", runID, err)
	}
	return rows > 0, nil
}

// AbortRunTree atomically aborts runID and every descendant run reachable
// through parent_run_id, along with any still-running task rows in that subtree.
// It uses one recursive-CTE statement per step (descendant set, run abort, task
// abort) so aborting a wide or deep tree does not need a round-trip per node.
// A run that already finished as SUCCESS/FAILED is never overwritten; pre-abort
// task logs are preserved. It returns the IDs of runs transitioned to KILLED.
func (s *Store) AbortRunTree(ctx context.Context, runID, taskSuffixNote string) ([]string, error) {
	if strings.TrimSpace(runID) == "" {
		return nil, nil
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)

	toKill, err := s.listRunningRunTreeIDs(ctx, runID)
	if err != nil {
		return nil, err
	}
	if len(toKill) == 0 {
		return nil, nil
	}

	if err := s.execAbortRuns(ctx, toKill, now); err != nil {
		return toKill, err
	}
	if err := s.execAbortTaskRuns(ctx, runID, now, taskSuffixNote); err != nil {
		return toKill, err
	}
	return toKill, nil
}

// treeCTE is the recursive descendant walk shared by the abort statements. The
// seed selects the root row, so the same text works on SQLite, PostgreSQL, and
// MySQL without casting.
const treeCTE = `WITH RECURSIVE run_tree(id) AS (
	SELECT id FROM runs WHERE id = ?
	UNION ALL
	SELECT r.id FROM runs r JOIN run_tree t ON r.parent_run_id = t.id
) `

// ListRunTreeIDs returns runID and every descendant run ID reachable via
// parent_run_id, using a single recursive query.
func (s *Store) ListRunTreeIDs(ctx context.Context, rootID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(treeCTE+`SELECT id FROM run_tree WHERE id IS NOT NULL`), rootID)
	if err != nil {
		return nil, fmt.Errorf("list run tree for %q: %w", rootID, err)
	}
	defer rows.Close()
	return scanRunTreeIDs(rows)
}

// listRunningRunTreeIDs returns only the tree runs still in RUNNING state.
func (s *Store) listRunningRunTreeIDs(ctx context.Context, rootID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		s.rebind(treeCTE+`SELECT t.id FROM run_tree t JOIN runs r ON r.id = t.id WHERE r.status = ?`),
		rootID, StatusRunning)
	if err != nil {
		return nil, fmt.Errorf("list running run tree for %q: %w", rootID, err)
	}
	defer rows.Close()
	return scanRunTreeIDs(rows)
}

func scanRunTreeIDs(rows *sql.Rows) ([]string, error) {
	ids := make([]string, 0, 8)
	seen := make(map[string]struct{}, 8)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan run tree id: %w", err)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate run tree: %w", err)
	}
	return ids, nil
}

func (s *Store) execAbortRuns(ctx context.Context, runIDs []string, now string) error {
	placeholders := make([]string, 0, len(runIDs))
	args := make([]any, 0, len(runIDs)+3)
	args = append(args, StatusKilled, now, StatusRunning)
	for _, id := range runIDs {
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	query := s.rebind(`UPDATE runs SET status = ?, finished_at = ? WHERE status = ? AND id IN (` +
		strings.Join(placeholders, ", ") + `)`)
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("abort runs: %w", err)
	}
	return nil
}

func (s *Store) execAbortTaskRuns(ctx context.Context, rootID, now, suffixNote string) error {
	concatExpr := `COALESCE(logs, '') || ?`
	switch s.dialect {
	case DialectMySQL:
		concatExpr = `CONCAT(COALESCE(logs, ''), ?)`
	}
	// The tree CTE's placeholder appears first in the statement, so the root ID
	// must be the first bound argument.
	var (
		err  error
		args []any
	)
	if suffixNote != "" {
		args = []any{rootID, StatusKilled, now, suffixNote, StatusRunning}
		_, err = s.db.ExecContext(ctx, s.rebind(treeCTE+`UPDATE task_runs SET status = ?, finished_at = ?, logs = `+concatExpr+`
			WHERE status = ? AND run_id IN (SELECT id FROM run_tree)`), args...)
	} else {
		args = []any{rootID, StatusKilled, now, StatusRunning}
		_, err = s.db.ExecContext(ctx, s.rebind(treeCTE+`UPDATE task_runs SET status = ?, finished_at = ?
			WHERE status = ? AND run_id IN (SELECT id FROM run_tree)`), args...)
	}
	if err != nil {
		return fmt.Errorf("abort task runs for tree %q: %w", rootID, err)
	}
	return nil
}

// FinishTaskRunIfRunning persists the terminal state of a task only while it is
// still RUNNING. It returns false when the task was already finalized (for
// example by a concurrent kill), in which case the caller may instead refresh
// logs via RefreshKilledTaskRunLogs.
func (s *Store) FinishTaskRunIfRunning(ctx context.Context, taskRunID int64, status string, exitCode int64, logs, outputsJSON string) (bool, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE task_runs SET status = ?, exit_code = ?, logs = ?, outputs_json = ?, finished_at = ? WHERE id = ? AND status = ?`),
		status, exitCode, logs, nullString(outputsJSON), now, taskRunID, StatusRunning,
	)
	if err != nil {
		return false, fmt.Errorf("finish task run %d: %w", taskRunID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("finish task run %d rows affected: %w", taskRunID, err)
	}
	return rows > 0, nil
}

// RefreshKilledTaskRunLogs updates the exit code and logs of an already-killed
// task run without changing its KILLED status, letting the engine persist the
// final pre-abort log snapshot.
func (s *Store) RefreshKilledTaskRunLogs(ctx context.Context, taskRunID int64, exitCode int64, logs string) error {
	_, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE task_runs SET exit_code = ?, logs = ? WHERE id = ? AND status = ?`),
		exitCode, logs, taskRunID, StatusKilled,
	)
	if err != nil {
		return fmt.Errorf("refresh killed task run %d: %w", taskRunID, err)
	}
	return nil
}

// CreateTaskRun inserts a new task execution record in RUNNING state and returns its ID.
func (s *Store) CreateTaskRun(ctx context.Context, runID, taskID string) (int64, error) {
	return s.CreateTaskRunWithMeta(ctx, runID, taskID, "", "")
}

// CreateTaskRunWithMeta inserts a new task execution record with runtime and image metadata.
func (s *Store) CreateTaskRunWithMeta(ctx context.Context, runID, taskID, runtimeName, imageName string) (int64, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	rt := nullString(runtimeName)
	img := nullString(imageName)

	if s.dialect == DialectPostgres {
		var id int64
		err := s.db.QueryRowContext(
			ctx,
			s.rebind(`INSERT INTO task_runs (run_id, task_id, status, started_at, runtime, image) VALUES (?, ?, ?, ?, ?, ?) RETURNING id`),
			runID, taskID, StatusRunning, now, rt, img,
		).Scan(&id)
		if err != nil {
			return 0, fmt.Errorf("insert task run for task %q: %w", taskID, err)
		}
		return id, nil
	}

	res, err := s.db.ExecContext(
		ctx,
		`INSERT INTO task_runs (run_id, task_id, status, started_at, runtime, image) VALUES (?, ?, ?, ?, ?, ?)`,
		runID, taskID, StatusRunning, now, rt, img,
	)
	if err != nil {
		return 0, fmt.Errorf("insert task run for task %q: %w", taskID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("retrieve task run id: %w", err)
	}
	return id, nil
}

// UpdateTaskRunLogs persists incremental log output while a task run is in progress.
func (s *Store) UpdateTaskRunLogs(ctx context.Context, taskRunID int64, logs string) error {
	_, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE task_runs SET logs = ? WHERE id = ?`),
		logs, taskRunID,
	)
	if err != nil {
		return fmt.Errorf("update task run %d logs: %w", taskRunID, err)
	}
	return nil
}

// FinishTaskRun records the final status, exit code, logs, and completion time of a task run.
func (s *Store) FinishTaskRun(ctx context.Context, taskRunID int64, status string, exitCode int64, logs string) error {
	return s.FinishTaskRunWithOutputs(ctx, taskRunID, status, exitCode, logs, "")
}

// FinishTaskRunWithOutputs records the final status, exit code, logs, serialized outputs, and completion time.
func (s *Store) FinishTaskRunWithOutputs(ctx context.Context, taskRunID int64, status string, exitCode int64, logs, outputsJSON string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	res, err := s.db.ExecContext(
		ctx,
		s.rebind(`UPDATE task_runs SET status = ?, exit_code = ?, logs = ?, outputs_json = ?, finished_at = ? WHERE id = ?`),
		status, exitCode, logs, nullString(outputsJSON), now, taskRunID,
	)
	if err != nil {
		return fmt.Errorf("update task run %d: %w", taskRunID, err)
	}
	rows, err := res.RowsAffected()
	if err == nil && rows == 0 {
		return fmt.Errorf("task run %d not found", taskRunID)
	}
	return nil
}

// GetRun retrieves a run record by ID.
func (s *Store) GetRun(ctx context.Context, runID string) (*RunRecord, error) {
	row := s.db.QueryRowContext(
		ctx,
		s.rebind(`SELECT `+runSelectCols+` FROM runs WHERE id = ?`),
		runID,
	)
	var rec RunRecord
	if err := row.Scan(
		&rec.ID,
		&rec.WorkflowName,
		&rec.Status,
		&rec.CreatedAt,
		&rec.FinishedAt,
		&rec.DefinitionJSON,
		&rec.ParentRunID,
		&rec.ParentTaskID,
		&rec.TriggeredBy,
	); err != nil {
		return nil, fmt.Errorf("get run %q: %w", runID, err)
	}
	return &rec, nil
}

// GetRunStats returns aggregate counts of runs by status.
func (s *Store) GetRunStats(ctx context.Context) (RunStats, error) {
	var stats RunStats
	row := s.db.QueryRowContext(ctx, `
		SELECT
			COUNT(*) AS total,
			COALESCE(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END), 0) AS success_cnt,
			COALESCE(SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 0) AS failed_cnt,
			COALESCE(SUM(CASE WHEN status = 'RUNNING' THEN 1 ELSE 0 END), 0) AS running_cnt,
			COALESCE(SUM(CASE WHEN status = 'KILLED' THEN 1 ELSE 0 END), 0) AS killed_cnt
		FROM runs
	`)
	if err := row.Scan(&stats.Total, &stats.Success, &stats.Failed, &stats.Running, &stats.Killed); err != nil {
		return stats, fmt.Errorf("query run stats: %w", err)
	}
	return stats, nil
}

// RunStatusPoint is a lightweight projection used to build time-series execution charts.
type RunStatusPoint struct {
	Status    string
	CreatedAt time.Time
}

// ListRunStatusPointsInRange returns execution statuses with parsed UTC timestamps inside [from, to).
func (s *Store) ListRunStatusPointsInRange(ctx context.Context, from, to time.Time) ([]RunStatusPoint, error) {
	if !to.After(from) {
		return nil, nil
	}
	// Widen SQL bounds slightly to tolerate fractional seconds / timezone offsets, then filter exactly in Go.
	low := from.UTC().Add(-14 * time.Hour).Format("2006-01-02T15:04:05")
	high := to.UTC().Add(14*time.Hour).Format("2006-01-02T15:04:05") + "z"

	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`SELECT status, created_at FROM runs WHERE created_at >= ? AND created_at <= ? ORDER BY created_at ASC`),
		low, high,
	)
	if err != nil {
		return nil, fmt.Errorf("query run status points: %w", err)
	}
	defer rows.Close()

	var points []RunStatusPoint
	for rows.Next() {
		var status, rawTS string
		if err := rows.Scan(&status, &rawTS); err != nil {
			return nil, fmt.Errorf("scan run status point: %w", err)
		}
		ts, err := time.Parse(time.RFC3339Nano, rawTS)
		if err != nil {
			continue
		}
		if ts.Before(from) || !ts.Before(to) {
			continue
		}
		points = append(points, RunStatusPoint{
			Status:    status,
			CreatedAt: ts,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate run status points: %w", err)
	}
	return points, nil
}

// RunQuery configures filtering and pagination when listing runs.
type RunQuery struct {
	Status string
	Search string
	Limit  int
	Offset int
}

func likePattern(raw string) string {
	esc := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")
	return "%" + esc.Replace(strings.ToLower(strings.TrimSpace(raw))) + "%"
}

// ListRuns returns runs ordered from newest to oldest, optionally filtered by status.
func (s *Store) ListRuns(ctx context.Context, limit int, statusFilter string) ([]RunRecord, error) {
	runs, _, err := s.ListRunsPage(ctx, RunQuery{
		Status: statusFilter,
		Limit:  limit,
	})
	return runs, err
}

// ListRunsPage returns matching runs ordered newest-first alongside the total match count.
func (s *Store) ListRunsPage(ctx context.Context, q RunQuery) ([]RunRecord, int, error) {
	var where []string
	var args []any

	if status := strings.TrimSpace(q.Status); status != "" {
		where = append(where, `status = ?`)
		args = append(args, status)
	}
	if strings.TrimSpace(q.Search) != "" {
		pat := likePattern(q.Search)
		where = append(where, `(LOWER(id) LIKE ? ESCAPE '!' OR LOWER(workflow_name) LIKE ? ESCAPE '!' OR LOWER(COALESCE(triggered_by, '')) LIKE ? ESCAPE '!')`)
		args = append(args, pat, pat, pat)
	}

	whereSQL := ""
	if len(where) > 0 {
		whereSQL = ` WHERE ` + strings.Join(where, ` AND `)
	}

	var total int
	if err := s.db.QueryRowContext(ctx, s.rebind(`SELECT COUNT(*) FROM runs`+whereSQL), args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count runs: %w", err)
	}

	query := `SELECT ` + runSelectCols + ` FROM runs` + whereSQL + ` ORDER BY created_at DESC`
	queryArgs := append([]any(nil), args...)
	limit := q.Limit
	if q.Offset > 0 && limit <= 0 {
		limit = 200
	}
	if limit > 0 {
		query += ` LIMIT ?`
		queryArgs = append(queryArgs, limit)
		if q.Offset > 0 {
			query += ` OFFSET ?`
			queryArgs = append(queryArgs, q.Offset)
		}
	}

	runs, err := s.queryRuns(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	return runs, total, nil
}

// ListRunsByWorkflow returns runs for a specific workflow ordered from newest to oldest.
func (s *Store) ListRunsByWorkflow(ctx context.Context, workflowName string, limit int) ([]RunRecord, error) {
	query := `SELECT ` + runSelectCols + ` FROM runs WHERE workflow_name = ? ORDER BY created_at DESC`
	args := []any{workflowName}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	return s.queryRuns(ctx, query, args...)
}

// ListChildRuns returns subflow runs triggered by parentRunID ordered chronologically.
func (s *Store) ListChildRuns(ctx context.Context, parentRunID string) ([]RunRecord, error) {
	query := `SELECT ` + runSelectCols + ` FROM runs WHERE parent_run_id = ? ORDER BY created_at ASC`
	return s.queryRuns(ctx, query, parentRunID)
}

// GetLatestRunByWorkflow returns the most recent RunRecord keyed by workflow_name.
func (s *Store) GetLatestRunByWorkflow(ctx context.Context) (map[string]RunRecord, error) {
	runs, err := s.queryRuns(ctx, `
		SELECT r.id, r.workflow_name, r.status, r.created_at, r.finished_at, r.definition_json, r.parent_run_id, r.parent_task_id, r.triggered_by
		FROM runs r
		INNER JOIN (
			SELECT workflow_name, MAX(created_at) AS max_created
			FROM runs
			GROUP BY workflow_name
		) latest ON r.workflow_name = latest.workflow_name AND r.created_at = latest.max_created
	`)
	if err != nil {
		return nil, err
	}
	res := make(map[string]RunRecord, len(runs))
	for _, r := range runs {
		res[r.WorkflowName] = r
	}
	return res, nil
}

func (s *Store) queryRuns(ctx context.Context, query string, args ...any) ([]RunRecord, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("query runs: %w", err)
	}
	defer rows.Close()

	var records []RunRecord
	for rows.Next() {
		var rec RunRecord
		if err := rows.Scan(
			&rec.ID,
			&rec.WorkflowName,
			&rec.Status,
			&rec.CreatedAt,
			&rec.FinishedAt,
			&rec.DefinitionJSON,
			&rec.ParentRunID,
			&rec.ParentTaskID,
			&rec.TriggeredBy,
		); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runs: %w", err)
	}
	return records, nil
}

// ListTaskRuns retrieves all task runs for a given run ID ordered by creation ID.
func (s *Store) ListTaskRuns(ctx context.Context, runID string) ([]TaskRunRecord, error) {
	rows, err := s.db.QueryContext(
		ctx,
		s.rebind(`SELECT id, run_id, task_id, status, exit_code, logs, started_at, finished_at, runtime, image, outputs_json FROM task_runs WHERE run_id = ? ORDER BY id ASC`),
		runID,
	)
	if err != nil {
		return nil, fmt.Errorf("list task runs for %q: %w", runID, err)
	}
	defer rows.Close()

	var records []TaskRunRecord
	for rows.Next() {
		var rec TaskRunRecord
		if err := rows.Scan(
			&rec.ID,
			&rec.RunID,
			&rec.TaskID,
			&rec.Status,
			&rec.ExitCode,
			&rec.Logs,
			&rec.StartedAt,
			&rec.FinishedAt,
			&rec.Runtime,
			&rec.Image,
			&rec.OutputsJSON,
		); err != nil {
			return nil, fmt.Errorf("scan task run: %w", err)
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task runs: %w", err)
	}
	return records, nil
}
