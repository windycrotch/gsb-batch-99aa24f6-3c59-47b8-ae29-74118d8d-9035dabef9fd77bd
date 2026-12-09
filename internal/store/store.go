// Package store — слой хранения: SQLite (pure Go), схема, репозитории.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"naparnikadmin/internal/config"
)

// ErrNotFound возвращается, когда запись отсутствует.
var ErrNotFound = errors.New("не найдено")

// Store — обёртка над базой.
type Store struct {
	db      *sql.DB
	touchDB *sql.DB
}

// Key — ключ Напарника (секрет хранится в зашифрованном виде).
type Key struct {
	OwnerIDs        []int64                `json:"owner_ids"`
	ServerToolRules config.ServerToolRules `json:"server_tool_rules,omitempty"`
	ID              int64                  `json:"id"`
	Name            string                 `json:"name"`
	KeyHint         string                 `json:"key_hint"`
	TariffLabel     string                 `json:"tariff_label"`
	Status          string                 `json:"status"`
	StatusText      string                 `json:"status_text"`
	Disabled        bool                   `json:"disabled"`
	CreatedAt       time.Time              `json:"created_at"`
}

// Token — токен доступа к шлюзу, привязанный к ключу Напарника.
type Token struct {
	ID          int64  `json:"id"`
	KeyID       int64  `json:"key_id"`
	Name        string `json:"name"`
	Provider    string `json:"provider"` // пусто — любой протокол
	Prefix      string `json:"prefix"`
	StreamMode  string `json:"stream_mode"`
	ServerTools string `json:"server_tools"` // auto | deny
	// SecretAvailable — есть ли шифртекст значения (у токенов, выпущенных раньше, его нет).
	SecretAvailable bool       `json:"secret_available"`
	Enabled         bool       `json:"enabled"`
	CreatedAt       time.Time  `json:"created_at"`
	LastUsedAt      *time.Time `json:"last_used_at"`
	RevokedAt       *time.Time `json:"revoked_at"`
}

// TokenSecret возвращает шифртекст значения токена (пустая строка — значение не сохранено).
func (s *Store) TokenSecret(ctx context.Context, id int64) (string, error) {
	var enc string
	err := s.db.QueryRowContext(ctx, `SELECT secret_enc FROM tokens WHERE id=?`, id).Scan(&enc)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return enc, err
}

// Session — привязка клиентской сессии к диалогу Напарника.
type Session struct {
	TokenID       int64          `json:"token_id"`
	Protocol      string         `json:"protocol"`
	SessionID     string         `json:"session_id"`
	Conversation  string         `json:"conversation"`
	Parent        string         `json:"parent"`
	ToolsJSON     string         `json:"-"`
	PendingJSON   string         `json:"-"`
	Fingerprint   string         `json:"fingerprint"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
	BranchContext *BranchContext `json:"branch_context,omitempty"`
}

// Sample — замер бюджета ключа.
type Sample struct {
	ID       int64      `json:"id"`
	KeyID    int64      `json:"key_id"`
	TS       time.Time  `json:"ts"`
	Used5h   float64    `json:"used_5h"`
	UsedWeek float64    `json:"used_week"`
	Reset5h  *time.Time `json:"resets_5h"`
	ResetWk  *time.Time `json:"resets_week"`
}

// LogEntry — запись журнала запросов.
type LogEntry struct {
	ID           int64     `json:"id"`
	TS           time.Time `json:"ts"`
	TokenID      int64     `json:"token_id"`
	KeyID        int64     `json:"key_id"`
	Protocol     string    `json:"protocol"`
	Model        string    `json:"model"`
	Status       int       `json:"status"`
	ErrorType    string    `json:"error_type"`
	PromptTokens int       `json:"prompt_tokens"`
	CompTokens   int       `json:"completion_tokens"`
	CachedTokens int       `json:"cached_tokens"`
	LatencyMS    int       `json:"latency_ms"`
	Stream       bool      `json:"stream"`
	// Prompt — последняя реплика пользователя (обрезается при записи).
	Prompt string        `json:"prompt"`
	Trace  *RequestTrace `json:"trace,omitempty"`
}

// RequestTrace хранит измерения движка в миллисекундах. Этапы ответа отсчитываются от входа в движок.
type RequestTrace struct {
	QueueMS         int64                                  `json:"queue_ms"`
	FirstPacketMS   *int64                                 `json:"first_packet_ms,omitempty"`
	FirstReplyMS    *int64                                 `json:"first_reply_ms,omitempty"`
	EngineMS        int64                                  `json:"engine_ms"`
	Dialog          string                                 `json:"dialog,omitempty"`
	ServerTools     []ServerToolDecision                   `json:"server_tools,omitempty"`
	ServerToolStats map[string]map[string]ServerToolCounts `json:"-"`
	BranchContext   *BranchContext                         `json:"branch_context,omitempty"`
}

type BranchContext struct {
	Branch           string    `json:"branch"`
	TokenCount       int       `json:"token_count"`
	MaxContextLength int       `json:"max_context_length"`
	MeasuredAt       time.Time `json:"measured_at"`
	BeforeCompact    bool      `json:"before_compact,omitempty"`
}

type ServerToolDecision struct {
	Name           string `json:"name"`
	Status         string `json:"status,omitempty"`
	ProgressMS     *int64 `json:"progress_ms,omitempty"`
	AcknowledgedMS *int64 `json:"acknowledged_ms,omitempty"`
	ResultStatus   string `json:"result_status,omitempty"`
	DurationMS     *int64 `json:"duration_ms,omitempty"`
	ReplyWaitMS    *int64 `json:"reply_wait_ms,omitempty"`
}

// Open открывает (и при необходимости создаёт) базу.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	file := "file:" + filepath.ToSlash(path)
	dsn := file +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	// Метка последнего использования не должна ждать пишущую транзакцию
	// на пути авторизации. У остальных записей остаётся обычный busy_timeout.
	s.touchDB, err = sql.Open("sqlite", file+"?_pragma=busy_timeout(0)&_pragma=synchronous(NORMAL)")
	if err != nil {
		db.Close()
		return nil, err
	}
	s.touchDB.SetMaxOpenConns(1)
	return s, nil
}

// Close закрывает базу.
func (s *Store) Close() error { return errors.Join(s.touchDB.Close(), s.db.Close()) }

func (s *Store) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS dashboard_users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL CHECK(role IN ('admin', 'user')),
    password_hash TEXT NOT NULL,
    disabled INTEGER NOT NULL DEFAULT 0,
    can_view_request_text INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS naparnik_keys (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	name TEXT NOT NULL,
	key_enc BLOB NOT NULL,
	key_hint TEXT NOT NULL,
	tariff_label TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'unknown',
	status_text TEXT NOT NULL DEFAULT '',
	disabled INTEGER NOT NULL DEFAULT 0,
	tool_rules_json TEXT NOT NULL DEFAULT '{}',
	created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS naparnik_key_owners (
	key_id INTEGER NOT NULL REFERENCES naparnik_keys(id) ON DELETE CASCADE,
	user_id INTEGER NOT NULL REFERENCES dashboard_users(id) ON DELETE CASCADE,
	PRIMARY KEY(key_id,user_id)
);
CREATE INDEX IF NOT EXISTS idx_naparnik_key_owners_user ON naparnik_key_owners(user_id,key_id);
CREATE TABLE IF NOT EXISTS tokens (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	key_id INTEGER NOT NULL REFERENCES naparnik_keys(id) ON DELETE CASCADE,
	name TEXT NOT NULL,
	provider TEXT NOT NULL DEFAULT '',
	prefix TEXT NOT NULL,
	hash TEXT NOT NULL UNIQUE,
	stream_mode TEXT NOT NULL DEFAULT '',
	server_tools TEXT NOT NULL DEFAULT 'auto',
	enabled INTEGER NOT NULL DEFAULT 1,
	created_at INTEGER NOT NULL,
	last_used_at INTEGER,
	revoked_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tokens_key ON tokens(key_id);
CREATE TABLE IF NOT EXISTS sessions (
	token_id INTEGER NOT NULL REFERENCES tokens(id) ON DELETE CASCADE,
	protocol TEXT NOT NULL,
	session_id TEXT NOT NULL,
	conversation TEXT NOT NULL,
	parent TEXT NOT NULL DEFAULT '',
	tools_json TEXT NOT NULL DEFAULT '',
	pending_json TEXT NOT NULL DEFAULT '',
	context_json TEXT NOT NULL DEFAULT 'null',
	fingerprint TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (token_id, protocol, session_id)
);
CREATE TABLE IF NOT EXISTS session_checkpoints (
	token_id INTEGER NOT NULL REFERENCES tokens(id) ON DELETE CASCADE,
	protocol TEXT NOT NULL,
	session_id TEXT NOT NULL,
	fingerprint TEXT NOT NULL,
	conversation TEXT NOT NULL,
	parent TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	PRIMARY KEY (token_id, protocol, session_id, fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_checkpoints_session ON session_checkpoints(token_id, protocol, session_id, created_at);
CREATE TABLE IF NOT EXISTS budget_samples (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	key_id INTEGER NOT NULL REFERENCES naparnik_keys(id) ON DELETE CASCADE,
	ts INTEGER NOT NULL,
	used_5h REAL NOT NULL,
	used_week REAL NOT NULL,
	resets_5h INTEGER,
	resets_week INTEGER
);
CREATE INDEX IF NOT EXISTS idx_samples_key_ts ON budget_samples(key_id, ts);
CREATE TABLE IF NOT EXISTS request_log (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	ts INTEGER NOT NULL,
	token_id INTEGER NOT NULL DEFAULT 0,
	key_id INTEGER NOT NULL DEFAULT 0,
	protocol TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	status INTEGER NOT NULL DEFAULT 0,
	error_type TEXT NOT NULL DEFAULT '',
	prompt_tokens INTEGER NOT NULL DEFAULT 0,
	completion_tokens INTEGER NOT NULL DEFAULT 0,
	cached_tokens INTEGER NOT NULL DEFAULT 0,
	latency_ms INTEGER NOT NULL DEFAULT 0,
	stream INTEGER NOT NULL DEFAULT 0,
	prompt TEXT NOT NULL DEFAULT '',
	trace_json TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_log_ts ON request_log(ts);
CREATE INDEX IF NOT EXISTS idx_log_key ON request_log(key_id, ts);
CREATE TABLE IF NOT EXISTS server_tool_daily (
	day TEXT NOT NULL,
	name TEXT NOT NULL,
	allowed INTEGER NOT NULL,
	rejected INTEGER NOT NULL,
	PRIMARY KEY(day, name)
);
CREATE TABLE IF NOT EXISTS alert_state (
	key_id INTEGER NOT NULL REFERENCES naparnik_keys(id) ON DELETE CASCADE,
	scope TEXT NOT NULL,
	value TEXT NOT NULL,
	PRIMARY KEY(key_id, scope)
);
CREATE TABLE IF NOT EXISTS alert_history (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	ts INTEGER NOT NULL,
	channel TEXT NOT NULL,
	event_json TEXT NOT NULL,
	status TEXT NOT NULL DEFAULT 'pending',
	error TEXT NOT NULL DEFAULT '',
	retry_of INTEGER UNIQUE
);
CREATE TABLE IF NOT EXISTS settings (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
`
	_, err := s.db.Exec(schema)
	if err != nil {
		return err
	}
	// Миграция: колонка ide переименована в provider (протокол важнее названия IDE).
	// На новой базе колонки ide нет — ошибка ожидаема и игнорируется.
	_, _ = s.db.Exec(`ALTER TABLE tokens RENAME COLUMN ide TO provider`)
	// Старые значения были названиями IDE, а не протоколами: сбрасываем их в «любой».
	_, _ = s.db.Exec(`UPDATE tokens SET provider='' WHERE provider NOT IN ('', 'openai', 'responses', 'anthropic', 'gemini')`)
	// Миграция: шифртекст токена, чтобы значение можно было выдать сотруднику повторно.
	// У токенов, выпущенных раньше, колонка пустая — значение восстановить нельзя.
	_, _ = s.db.Exec(`ALTER TABLE tokens ADD COLUMN secret_enc TEXT NOT NULL DEFAULT ''`)
	// Миграция: текст вопроса пользователя в журнале запросов.
	// У старых записей он пустой — тогда содержимое не сохранялось.
	_, _ = s.db.Exec(`ALTER TABLE request_log ADD COLUMN prompt TEXT NOT NULL DEFAULT ''`)
	for _, migration := range []struct{ check, alter string }{
		{`SELECT count(*) FROM pragma_table_info('dashboard_users') WHERE name='can_view_request_text'`, `ALTER TABLE dashboard_users ADD COLUMN can_view_request_text INTEGER NOT NULL DEFAULT 0`},
		{`SELECT count(*) FROM pragma_table_info('sessions') WHERE name='pending_json'`, `ALTER TABLE sessions ADD COLUMN pending_json TEXT NOT NULL DEFAULT ''`},
		{`SELECT count(*) FROM pragma_table_info('sessions') WHERE name='context_json'`, `ALTER TABLE sessions ADD COLUMN context_json TEXT NOT NULL DEFAULT 'null'`},
		{`SELECT count(*) FROM pragma_table_info('request_log') WHERE name='trace_json'`, `ALTER TABLE request_log ADD COLUMN trace_json TEXT NOT NULL DEFAULT ''`},
		{`SELECT count(*) FROM pragma_table_info('naparnik_keys') WHERE name='tool_rules_json'`, `ALTER TABLE naparnik_keys ADD COLUMN tool_rules_json TEXT NOT NULL DEFAULT '{}'`},
	} {
		var exists int
		if err := s.db.QueryRow(migration.check).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			if _, err := s.db.Exec(migration.alter); err != nil {
				// Другой экземпляр мог успеть применить миграцию.
				if checkErr := s.db.QueryRow(migration.check).Scan(&exists); checkErr != nil || exists == 0 {
					return err
				}
			}
		}
	}
	return s.migrateKeyOwners()
}

// ---------- ключи ----------

// CreateKey добавляет ключ Напарника.
func (s *Store) CreateKey(ctx context.Context, name, hint string, enc []byte) (int64, error) {
	return s.CreateOwnedKey(ctx, name, hint, "", enc, nil)
}

func (s *Store) CreateOwnedKey(ctx context.Context, name, hint, tariff string, enc []byte, owners []int64) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var id int64
	err = tx.QueryRowContext(ctx,
		`INSERT INTO naparnik_keys(name,key_enc,key_hint,created_at,tariff_label) VALUES(?,?,?,?,?) RETURNING id`,
		name, enc, hint, time.Now().Unix(), tariff).Scan(&id)
	if err != nil {
		return 0, err
	}
	if err := insertKeyOwners(ctx, tx, id, owners); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

// KeyNameExists сообщает, занято ли название ключа.
// Сравнение без учёта регистра делается в Go: SQLite lower() сворачивает только латиницу.
func (s *Store) KeyNameExists(ctx context.Context, name string, exceptID int64) (bool, error) {
	return s.KeyNameExistsForOwner(ctx, name, exceptID, 0)
}

func (s *Store) KeyNameExistsForOwner(ctx context.Context, name string, exceptID, ownerID int64) (bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name FROM naparnik_keys
		WHERE id<>? AND (?=0 OR id IN (SELECT key_id FROM naparnik_key_owners WHERE user_id=?))`,
		exceptID, ownerID, ownerID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	want := strings.TrimSpace(name)
	for rows.Next() {
		var id int64
		var have string
		if err := rows.Scan(&id, &have); err != nil {
			return false, err
		}
		if strings.EqualFold(strings.TrimSpace(have), want) {
			return true, nil
		}
	}
	return false, rows.Err()
}

// UpdateKeyHint обновляет отображаемую подсказку ключа.
func (s *Store) UpdateKeyHint(ctx context.Context, id int64, hint string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE naparnik_keys SET key_hint=? WHERE id=?`, hint, id)
	return err
}

// ListKeys возвращает все ключи без секретов.
func (s *Store) ListKeys(ctx context.Context) ([]Key, error) {
	return s.ListKeysForOwner(ctx, 0)
}

func (s *Store) ListKeysForOwner(ctx context.Context, ownerID int64) ([]Key, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+keyColumns+` FROM naparnik_keys
		 WHERE (?=0 OR id IN (SELECT key_id FROM naparnik_key_owners WHERE user_id=?)) ORDER BY id`, ownerID, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Key
	for rows.Next() {
		k, err := scanKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// GetKey возвращает ключ по id.
func (s *Store) GetKey(ctx context.Context, id int64) (Key, error) {
	return scanKey(s.db.QueryRowContext(ctx,
		`SELECT `+keyColumns+` FROM naparnik_keys WHERE id=?`, id))
}

func scanKey(row interface{ Scan(...any) error }) (Key, error) {
	var k Key
	var created int64
	var disabled int
	var rules, owners []byte
	err := row.Scan(&k.ID, &k.Name, &k.KeyHint, &k.TariffLabel, &k.Status, &k.StatusText, &disabled, &created, &rules, &owners)
	if errors.Is(err, sql.ErrNoRows) {
		return k, ErrNotFound
	}
	if err != nil {
		return k, err
	}
	k.Disabled = disabled != 0
	k.CreatedAt = time.Unix(created, 0)
	if err := json.Unmarshal(owners, &k.OwnerIDs); err != nil {
		return k, err
	}
	return k, json.Unmarshal(rules, &k.ServerToolRules)
}

// KeySecret возвращает шифротекст секрета ключа.
func (s *Store) KeySecret(ctx context.Context, id int64) ([]byte, error) {
	var enc []byte
	err := s.db.QueryRowContext(ctx, `SELECT key_enc FROM naparnik_keys WHERE id=?`, id).Scan(&enc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return enc, err
}

// KeySecretForToken resolves the upstream credential without reading the IDE token.
func (s *Store) KeySecretForToken(ctx context.Context, tokenID int64) ([]byte, error) {
	var enc []byte
	err := s.db.QueryRowContext(ctx, `SELECT k.key_enc FROM naparnik_keys k JOIN tokens t ON t.key_id=k.id WHERE t.id=?`, tokenID).Scan(&enc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return enc, err
}

// UpdateKeyStatus сохраняет результат проверки ключа.
func (s *Store) UpdateKeyStatus(ctx context.Context, id int64, status, text string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE naparnik_keys SET status=?, status_text=? WHERE id=?`, status, text, id)
	return err
}

type KeyUpdate struct {
	OwnerIDs          *[]int64
	Name, TariffLabel string
	Disabled          bool
	ServerToolRules   config.ServerToolRules
	Secret            []byte
	Hint              string
}

// UpdateKey сохраняет настройки ключа атомарно, включая возможную замену секрета.
func (s *Store) UpdateKey(ctx context.Context, id int64, update KeyUpdate) error {
	var encodedRules, secret, hint any
	if update.ServerToolRules != nil {
		data, err := json.Marshal(update.ServerToolRules)
		if err != nil {
			return err
		}
		encodedRules = string(data)
	}
	if len(update.Secret) != 0 {
		secret, hint = update.Secret, update.Hint
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE naparnik_keys SET name=?, tariff_label=?, disabled=?,
		tool_rules_json=COALESCE(?,tool_rules_json), key_enc=COALESCE(?,key_enc), key_hint=COALESCE(?,key_hint),
		status=CASE WHEN ? THEN 'unknown' ELSE status END, status_text=CASE WHEN ? THEN '' ELSE status_text END WHERE id=?`,
		update.Name, update.TariffLabel, boolInt(update.Disabled), encodedRules, secret, hint, secret != nil, secret != nil, id); err != nil {
		return err
	}
	if update.OwnerIDs != nil {
		if _, err := tx.ExecContext(ctx, `DELETE FROM naparnik_key_owners WHERE key_id=?`, id); err != nil {
			return err
		}
		if err := insertKeyOwners(ctx, tx, id, *update.OwnerIDs); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteKey удаляет ключ вместе с токенами и сессиями (каскадом).
func (s *Store) DeleteKey(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM naparnik_keys WHERE id=?`, id)
	return err
}

// ---------- токены ----------

// CreateToken сохраняет токен (хеш) и возвращает id.
func (s *Store) CreateToken(ctx context.Context, t Token, hash, enc string) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO tokens(key_id, name, provider, prefix, hash, secret_enc, stream_mode, server_tools, enabled, created_at)
		 VALUES(?,?,?,?,?,?,?,?,?,?)`,
		t.KeyID, t.Name, t.Provider, t.Prefix, hash, enc, t.StreamMode, t.ServerTools, boolInt(t.Enabled), time.Now().Unix())
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// ListTokens возвращает токены, при необходимости — только для одного ключа.
func (s *Store) ListTokens(ctx context.Context, keyID int64) ([]Token, error) {
	return s.ListTokensForOwner(ctx, keyID, 0)
}

func (s *Store) ListTokensForOwner(ctx context.Context, keyID, ownerID int64) ([]Token, error) {
	q := `SELECT id, key_id, name, provider, prefix, stream_mode, server_tools, enabled, created_at, last_used_at, revoked_at,
		secret_enc<>'' FROM tokens WHERE 1=1`
	args := []any{}
	if keyID > 0 {
		q += ` AND key_id=?`
		args = append(args, keyID)
	}
	if ownerID > 0 {
		q += ` AND key_id IN (SELECT key_id FROM naparnik_key_owners WHERE user_id=?)`
		args = append(args, ownerID)
	}
	q += ` ORDER BY id`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Token
	for rows.Next() {
		var t Token
		var enabled, created, hasSecret int
		var lastUsed, revoked sql.NullInt64
		if err := rows.Scan(&t.ID, &t.KeyID, &t.Name, &t.Provider, &t.Prefix, &t.StreamMode, &t.ServerTools,
			&enabled, &created, &lastUsed, &revoked, &hasSecret); err != nil {
			return nil, err
		}
		t.Enabled = enabled != 0
		t.SecretAvailable = hasSecret != 0
		t.CreatedAt = time.Unix(int64(created), 0)
		if lastUsed.Valid {
			v := time.Unix(lastUsed.Int64, 0)
			t.LastUsedAt = &v
		}
		if revoked.Valid {
			v := time.Unix(revoked.Int64, 0)
			t.RevokedAt = &v
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ResolveToken ищет активный токен по хешу.
func (s *Store) ResolveToken(ctx context.Context, hash string) (Token, error) {
	var t Token
	var enabled, created int
	var lastUsed, revoked sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, key_id, name, provider, prefix, stream_mode, server_tools, enabled, created_at, last_used_at, revoked_at
		 FROM tokens WHERE hash=?`, hash).
		Scan(&t.ID, &t.KeyID, &t.Name, &t.Provider, &t.Prefix, &t.StreamMode, &t.ServerTools, &enabled, &created, &lastUsed, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	if err != nil {
		return t, err
	}
	t.Enabled = enabled != 0
	t.CreatedAt = time.Unix(int64(created), 0)
	if lastUsed.Valid {
		v := time.Unix(lastUsed.Int64, 0)
		t.LastUsedAt = &v
	}
	if revoked.Valid {
		v := time.Unix(revoked.Int64, 0)
		t.RevokedAt = &v
	}
	return t, nil
}

// TouchToken отмечает время последнего использования, если база свободна.
func (s *Store) TouchToken(ctx context.Context, id int64) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	now := time.Now().Unix()
	_, _ = s.touchDB.ExecContext(ctx, `UPDATE tokens SET last_used_at=? WHERE id=? AND (last_used_at IS NULL OR last_used_at<?)`, now, id, now)
}

// UpdateToken меняет название, провайдера, режим потока, политику серверных инструментов и активность.
func (s *Store) UpdateToken(ctx context.Context, t Token) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE tokens SET key_id=?, name=?, provider=?, stream_mode=?, server_tools=?, enabled=? WHERE id=?`,
		t.KeyID, t.Name, t.Provider, t.StreamMode, t.ServerTools, boolInt(t.Enabled), t.ID)
	return err
}

// RevokeToken помечает токен отозванным.
func (s *Store) RevokeToken(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE tokens SET enabled=0, revoked_at=? WHERE id=?`, time.Now().Unix(), id)
	return err
}

// RotateToken заменяет значение токена новым: хеш, префикс и шифртекст.
// Токен при этом снова становится активным (снимается отзыв).
func (s *Store) RotateToken(ctx context.Context, id int64, hash, prefix, enc string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE tokens SET hash=?, prefix=?, secret_enc=?, enabled=1, revoked_at=NULL WHERE id=?`,
		hash, prefix, enc, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// ---------- сессии ----------

// GetSession читает привязку сессии.
func (s *Store) GetSession(ctx context.Context, tokenID int64, protocol, sessionID string) (Session, error) {
	return scanSession(s.db.QueryRowContext(ctx,
		`SELECT token_id, protocol, session_id, conversation, parent, tools_json, pending_json, fingerprint, created_at, updated_at, context_json
		 FROM sessions WHERE token_id=? AND protocol=? AND session_id=?`, tokenID, protocol, sessionID))
}

func scanSession(row interface{ Scan(...any) error }) (Session, error) {
	var ss Session
	var created, updated int64
	var snapshot []byte
	err := row.Scan(&ss.TokenID, &ss.Protocol, &ss.SessionID, &ss.Conversation, &ss.Parent, &ss.ToolsJSON, &ss.PendingJSON, &ss.Fingerprint, &created, &updated, &snapshot)
	if errors.Is(err, sql.ErrNoRows) {
		return ss, ErrNotFound
	}
	if err != nil {
		return ss, err
	}
	ss.CreatedAt = time.Unix(created, 0)
	ss.UpdatedAt = time.Unix(updated, 0)
	return ss, json.Unmarshal(snapshot, &ss.BranchContext)
}

// SaveSession создаёт или обновляет привязку.
func (s *Store) SaveSession(ctx context.Context, ss Session) error {
	now := time.Now().Unix()
	snapshot, err := json.Marshal(ss.BranchContext)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO sessions(token_id, protocol, session_id, conversation, parent, tools_json, pending_json, fingerprint, created_at, updated_at, context_json)
	 VALUES(?,?,?,?,?,?,?,?,?,?,?)
		 ON CONFLICT(token_id, protocol, session_id) DO UPDATE SET
		   conversation=excluded.conversation, parent=excluded.parent,
	   tools_json=excluded.tools_json, pending_json=excluded.pending_json, fingerprint=excluded.fingerprint,
	   updated_at=excluded.updated_at, context_json=excluded.context_json`,
		ss.TokenID, ss.Protocol, ss.SessionID, ss.Conversation, ss.Parent, ss.ToolsJSON, ss.PendingJSON, ss.Fingerprint, now, now, string(snapshot))
	return err
}

// ClearPending снимает признак восстановления, только если в строке всё ещё
// лежит ожидаемое значение. Отложенная очистка так не затрёт более новую привязку.
func (s *Store) ClearPending(ctx context.Context, tokenID int64, protocol, sessionID, expected string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE sessions SET pending_json='' WHERE token_id=? AND protocol=? AND session_id=? AND pending_json=?`,
		tokenID, protocol, sessionID, expected)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// DeleteSession удаляет привязку и контрольные точки одной транзакцией.
func (s *Store) DeleteSession(ctx context.Context, tokenID int64, protocol, sessionID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deleteCheckpoints(ctx, tx, tokenID, protocol, sessionID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE token_id=? AND protocol=? AND session_id=?`,
		tokenID, protocol, sessionID); err != nil {
		return err
	}
	return tx.Commit()
}

// DeleteAllSessions очищает все привязки и контрольные точки одной транзакцией.
func (s *Store) DeleteAllSessions(ctx context.Context) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM session_checkpoints`); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM sessions`)
	if err != nil {
		return 0, err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return count, nil
}

// ---------- контрольные точки истории ----------

// Checkpoint — отпечаток реплики ассистента и место, где эта реплика находится
// в диалоге Напарника. Клиент может откатить или отредактировать историю, поэтому
// продолжать «последний отправленный» диалог вслепую нельзя: точку ищем по тому,
// что клиент реально прислал.
type Checkpoint struct {
	TokenID      int64     `json:"token_id"`
	Protocol     string    `json:"protocol"`
	SessionID    string    `json:"session_id"`
	Fingerprint  string    `json:"fingerprint"`
	Conversation string    `json:"conversation"`
	Parent       string    `json:"parent"`
	CreatedAt    time.Time `json:"created_at"`
}

// checkpointLimit — сколько последних контрольных точек храним на одну сессию.
const checkpointLimit = 64

// SaveCheckpoint запоминает точку и обрезает историю сессии до checkpointLimit.
func (s *Store) SaveCheckpoint(ctx context.Context, cp Checkpoint) error {
	now := time.Now().Unix()
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO session_checkpoints(token_id, protocol, session_id, fingerprint, conversation, parent, created_at)
		 VALUES(?,?,?,?,?,?,?)
		 ON CONFLICT(token_id, protocol, session_id, fingerprint) DO UPDATE SET
		   conversation=excluded.conversation, parent=excluded.parent, created_at=excluded.created_at`,
		cp.TokenID, cp.Protocol, cp.SessionID, cp.Fingerprint, cp.Conversation, cp.Parent, now); err != nil {
		return err
	}
	// Держим только свежие точки: иначе длинный чат растёт без предела.
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM session_checkpoints
		 WHERE token_id=? AND protocol=? AND session_id=? AND fingerprint NOT IN (
		   SELECT fingerprint FROM session_checkpoints
		   WHERE token_id=? AND protocol=? AND session_id=?
		   ORDER BY created_at DESC, rowid DESC LIMIT ?)`,
		cp.TokenID, cp.Protocol, cp.SessionID,
		cp.TokenID, cp.Protocol, cp.SessionID, checkpointLimit)
	return err
}

// FindCheckpoint ищет точку по отпечатку реплики ассистента.
func (s *Store) FindCheckpoint(ctx context.Context, tokenID int64, protocol, sessionID, fingerprint string) (Checkpoint, bool, error) {
	var cp Checkpoint
	var created int64
	err := s.db.QueryRowContext(ctx,
		`SELECT token_id, protocol, session_id, fingerprint, conversation, parent, created_at
		 FROM session_checkpoints
		 WHERE token_id=? AND protocol=? AND session_id=? AND fingerprint=?`,
		tokenID, protocol, sessionID, fingerprint).
		Scan(&cp.TokenID, &cp.Protocol, &cp.SessionID, &cp.Fingerprint, &cp.Conversation, &cp.Parent, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return cp, false, nil
	}
	if err != nil {
		return cp, false, err
	}
	cp.CreatedAt = time.Unix(created, 0)
	return cp, true, nil
}

// CountCheckpoints возвращает число точек сессии — для тестов и диагностики.
func (s *Store) CountCheckpoints(ctx context.Context, tokenID int64, protocol, sessionID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM session_checkpoints WHERE token_id=? AND protocol=? AND session_id=?`,
		tokenID, protocol, sessionID).Scan(&n)
	return n, err
}

// DeleteCheckpoints забывает все точки сессии: сброс диалога и восстановление
// после ответа «диалог не найден».
func (s *Store) DeleteCheckpoints(ctx context.Context, tokenID int64, protocol, sessionID string) error {
	return deleteCheckpoints(ctx, s.db, tokenID, protocol, sessionID)
}

type contextExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func deleteCheckpoints(ctx context.Context, db contextExecer, tokenID int64, protocol, sessionID string) error {
	_, err := db.ExecContext(ctx,
		`DELETE FROM session_checkpoints WHERE token_id=? AND protocol=? AND session_id=?`,
		tokenID, protocol, sessionID)
	return err
}

// ListSessions возвращает привязки для отображения в админке.
func (s *Store) ListSessions(ctx context.Context, limit int) ([]Session, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT token_id, protocol, session_id, conversation, parent, '', '', fingerprint, created_at, updated_at, context_json
		 FROM sessions ORDER BY updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Session
	for rows.Next() {
		ss, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ss)
	}
	return out, rows.Err()
}

// PurgeSessions удаляет привязки старше указанного момента.
func (s *Store) PurgeSessions(ctx context.Context, olderThan time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM session_checkpoints AS cp
		WHERE NOT EXISTS (SELECT 1 FROM sessions AS s WHERE s.token_id=cp.token_id
		AND s.protocol=cp.protocol AND s.session_id=cp.session_id AND s.updated_at>=?)`, olderThan.Unix()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE updated_at < ?`, olderThan.Unix()); err != nil {
		return err
	}
	return tx.Commit()
}

// ---------- бюджет ----------

// AddSample сохраняет замер бюджета.
func (s *Store) AddSample(ctx context.Context, sm Sample) error {
	var r5, rw any
	if sm.Reset5h != nil {
		r5 = sm.Reset5h.Unix()
	}
	if sm.ResetWk != nil {
		rw = sm.ResetWk.Unix()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO budget_samples(key_id, ts, used_5h, used_week, resets_5h, resets_week) VALUES(?,?,?,?,?,?)`,
		sm.KeyID, sm.TS.Unix(), sm.Used5h, sm.UsedWeek, r5, rw)
	return err
}

// LatestSample возвращает последний замер ключа.
func (s *Store) LatestSample(ctx context.Context, keyID int64) (Sample, error) {
	var sm Sample
	var ts int64
	var r5, rw sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, key_id, ts, used_5h, used_week, resets_5h, resets_week FROM budget_samples
		 WHERE key_id=? ORDER BY ts DESC LIMIT 1`, keyID).
		Scan(&sm.ID, &sm.KeyID, &ts, &sm.Used5h, &sm.UsedWeek, &r5, &rw)
	if errors.Is(err, sql.ErrNoRows) {
		return sm, ErrNotFound
	}
	if err != nil {
		return sm, err
	}
	sm.TS = time.Unix(ts, 0)
	if r5.Valid {
		v := time.Unix(r5.Int64, 0)
		sm.Reset5h = &v
	}
	if rw.Valid {
		v := time.Unix(rw.Int64, 0)
		sm.ResetWk = &v
	}
	return sm, nil
}

// Samples возвращает замеры ключа начиная с момента since.
func (s *Store) Samples(ctx context.Context, keyID int64, since time.Time) ([]Sample, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, key_id, ts, used_5h, used_week, resets_5h, resets_week FROM budget_samples
		 WHERE key_id=? AND ts>=? ORDER BY ts`, keyID, since.Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Sample
	for rows.Next() {
		var sm Sample
		var ts int64
		var r5, rw sql.NullInt64
		if err := rows.Scan(&sm.ID, &sm.KeyID, &ts, &sm.Used5h, &sm.UsedWeek, &r5, &rw); err != nil {
			return nil, err
		}
		sm.TS = time.Unix(ts, 0)
		if r5.Valid {
			v := time.Unix(r5.Int64, 0)
			sm.Reset5h = &v
		}
		if rw.Valid {
			v := time.Unix(rw.Int64, 0)
			sm.ResetWk = &v
		}
		out = append(out, sm)
	}
	return out, rows.Err()
}

// ---------- журнал ----------

// LogRequest пишет запись журнала.
func (s *Store) LogRequest(ctx context.Context, e LogEntry) error {
	var trace string
	if e.Trace != nil {
		encoded, err := json.Marshal(e.Trace)
		if err != nil {
			return err
		}
		trace = string(encoded)
	}
	const insert = `INSERT INTO request_log(ts, token_id, key_id, protocol, model, status, error_type,
		 prompt_tokens, completion_tokens, cached_tokens, latency_ms, stream, prompt, trace_json)
		 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	args := []any{e.TS.Unix(), e.TokenID, e.KeyID, e.Protocol, e.Model, e.Status, e.ErrorType,
		e.PromptTokens, e.CompTokens, e.CachedTokens, e.LatencyMS, boolInt(e.Stream), cutRunes(e.Prompt, promptLimit), trace}
	if e.Trace == nil || len(e.Trace.ServerToolStats) == 0 {
		_, err := s.db.ExecContext(ctx, insert, args...)
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, insert, args...); err != nil {
		return err
	}
	if err := updateServerToolDaily(ctx, tx, e.Trace.ServerToolStats); err != nil {
		return err
	}
	return tx.Commit()
}

// promptLimit — сколько символов вопроса храним в журнале.
const promptLimit = 2000

// cutRunes обрезает строку по количеству символов, не ломая UTF-8.
func cutRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// PurgeLog удаляет записи журнала старше before. Нулевое время — удалить всё.
func (s *Store) PurgeLog(ctx context.Context, before time.Time) (int64, error) {
	var (
		res sql.Result
		err error
	)
	if before.IsZero() {
		res, err = s.db.ExecContext(ctx, `DELETE FROM request_log`)
	} else {
		res, err = s.db.ExecContext(ctx, `DELETE FROM request_log WHERE ts < ?`, before.Unix())
	}
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// LogFilter — фильтр журнала.
type LogFilter struct {
	OwnerID               int64
	AllowOwnedRequestText bool
	KeyID                 int64
	TokenID               int64
	Protocol              string
	Status                int
	StatusGroup           string
	ErrorCause            string
	TraceGroup            string
	Since                 time.Time
	Until                 time.Time
	Limit                 int
	Offset                int
	// All отключает постраничный лимит — нужно для выгрузки журнала в файл.
	All bool
}

// QueryLog возвращает записи журнала и общее количество.
func (s *Store) QueryLog(ctx context.Context, f LogFilter) ([]LogEntry, int, error) {
	where := "WHERE 1=1"
	args := []any{}
	if f.OwnerID > 0 {
		where += ` AND key_id IN (SELECT key_id FROM naparnik_key_owners WHERE user_id=?)`
		args = append(args, f.OwnerID)
	}
	if f.KeyID > 0 {
		where += " AND key_id=?"
		args = append(args, f.KeyID)
	}
	if f.TokenID > 0 {
		where += " AND token_id=?"
		args = append(args, f.TokenID)
	}
	if f.Protocol != "" {
		where += " AND protocol=?"
		args = append(args, f.Protocol)
	}
	if f.Status > 0 {
		where += " AND status=?"
		args = append(args, f.Status)
	}
	switch f.StatusGroup {
	case "errors":
		where += " AND status>=400"
	case "success":
		where += " AND status<400"
	}
	if f.ErrorCause != "" {
		where += " AND (" + logErrorCause + ")=?"
		args = append(args, f.ErrorCause)
	}
	switch f.TraceGroup {
	case "queue":
		where += " AND " + logTraceQueue + " IS NOT NULL"
	case "recovery":
		where += " AND " + logTraceRecovery
	}
	if !f.Since.IsZero() {
		where += " AND ts>=?"
		args = append(args, f.Since.Unix())
	}
	if !f.Until.IsZero() {
		where += " AND ts<=?"
		args = append(args, f.Until.Unix())
	}
	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM request_log `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if f.Limit <= 0 {
		f.Limit = 50
	}
	prompt, trace := "prompt", "trace_json"
	if f.OwnerID > 0 {
		trace = "''"
		if !f.AllowOwnedRequestText {
			prompt = "''"
		}
	}
	q := `SELECT id, ts, token_id, key_id, protocol, model, status, error_type,
	         prompt_tokens, completion_tokens, cached_tokens, latency_ms, stream, ` + prompt + `, ` + trace + `
	      FROM request_log ` + where + ` ORDER BY ts DESC, id DESC`
	params := args
	if !f.All {
		if f.Limit <= 0 {
			f.Limit = 50
		}
		q += ` LIMIT ? OFFSET ?`
		params = append(params, f.Limit, f.Offset)
	}
	rows, err := s.db.QueryContext(ctx, q, params...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []LogEntry
	for rows.Next() {
		var e LogEntry
		var ts int64
		var stream int
		var trace string
		if err := rows.Scan(&e.ID, &ts, &e.TokenID, &e.KeyID, &e.Protocol, &e.Model, &e.Status, &e.ErrorType,
			&e.PromptTokens, &e.CompTokens, &e.CachedTokens, &e.LatencyMS, &stream, &e.Prompt, &trace); err != nil {
			return nil, 0, err
		}
		if trace != "" {
			var timing RequestTrace
			if json.Unmarshal([]byte(trace), &timing) == nil {
				e.Trace = &timing
			}
		}
		e.TS = time.Unix(ts, 0)
		e.Stream = stream != 0
		out = append(out, e)
	}
	return out, total, rows.Err()
}

// Usage — агрегированный расход по ключу или токену.
type Usage struct {
	Requests   int     `json:"requests"`
	Errors     int     `json:"errors"`
	Prompt     int     `json:"prompt_tokens"`
	Completion int     `json:"completion_tokens"`
	Cached     int     `json:"cached_tokens"`
	AvgLatency int     `json:"avg_latency_ms"`
	SuccessPct float64 `json:"success_pct"`
}

// UsageForKey считает агрегаты по ключу с момента since.
func (s *Store) UsageForKey(ctx context.Context, keyID int64, since time.Time) (Usage, error) {
	var u Usage
	var avgLatency sql.NullFloat64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(CASE WHEN status>=400 THEN 1 ELSE 0 END),0),
		        COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0),
		        COALESCE(SUM(cached_tokens),0), COALESCE(AVG(latency_ms),0)
		 FROM request_log WHERE key_id=? AND ts>=?`, keyID, since.Unix()).
		Scan(&u.Requests, &u.Errors, &u.Prompt, &u.Completion, &u.Cached, &avgLatency)
	if err != nil {
		return u, err
	}
	// AVG возвращается как REAL — приводим к int отдельно, иначе Scan падает.
	if avgLatency.Valid {
		u.AvgLatency = int(avgLatency.Float64)
	}
	if u.Requests > 0 {
		u.SuccessPct = float64(u.Requests-u.Errors) / float64(u.Requests) * 100
	}
	return u, nil
}

// TokenUsage — расход по конкретному токену.
type TokenUsage struct {
	TokenID    int64   `json:"token_id"`
	TokenName  string  `json:"token_name"`
	Provider   string  `json:"provider"`
	Requests   int     `json:"requests"`
	Prompt     int     `json:"prompt_tokens"`
	Completion int     `json:"completion_tokens"`
	Cached     int     `json:"cached_tokens"`
	LastUsedAt *string `json:"last_used_at"`
}

// UsageByToken разбивает расход ключа по токенам.
func (s *Store) UsageByToken(ctx context.Context, keyID int64, since time.Time) ([]TokenUsage, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT t.id, t.name, t.provider,
		        COUNT(l.id), COALESCE(SUM(l.prompt_tokens),0), COALESCE(SUM(l.completion_tokens),0),
		        COALESCE(SUM(l.cached_tokens),0), MAX(l.ts)
		 FROM tokens t LEFT JOIN request_log l
		   ON l.token_id=t.id AND l.key_id=t.key_id AND l.ts>=?
		 WHERE t.key_id=?
		 GROUP BY t.id ORDER BY COUNT(l.id) DESC`, since.Unix(), keyID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TokenUsage
	for rows.Next() {
		var u TokenUsage
		var last sql.NullInt64
		if err := rows.Scan(&u.TokenID, &u.TokenName, &u.Provider, &u.Requests, &u.Prompt, &u.Completion, &u.Cached, &last); err != nil {
			return nil, err
		}
		if last.Valid {
			v := time.Unix(last.Int64, 0).UTC().Format(time.RFC3339)
			u.LastUsedAt = &v
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// SeriesPoint — точка временного ряда для графиков.
type SeriesPoint struct {
	TS       time.Time `json:"ts"`
	Requests int       `json:"requests"`
	Tokens   int       `json:"tokens"`
	Input    int       `json:"input_tokens"`
	Cached   int       `json:"cached_tokens"`
	Output   int       `json:"output_tokens"`
	UsedWeek float64   `json:"used_week"`
	Used5h   float64   `json:"used_5h"`
}

// SeriesByHour отдаёт почасовой ряд запросов и последний замер бюджета в каждом часе.
func (s *Store) SeriesByHour(ctx context.Context, keyID, tokenID int64, since, until time.Time) ([]SeriesPoint, error) {
	where := " WHERE key_id=? AND ts>=? AND ts<?"
	args := []any{keyID, since.Unix(), until.Unix()}
	if tokenID > 0 {
		where += " AND token_id=?"
		args = append(args, tokenID)
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT (ts/3600)*3600 AS bucket,
		        COUNT(*), SUM(prompt_tokens), SUM(MAX(0, MIN(cached_tokens, prompt_tokens))), SUM(completion_tokens)
		 FROM request_log`+where+` GROUP BY bucket ORDER BY bucket`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := map[int64]*SeriesPoint{}
	var order []int64
	for rows.Next() {
		var bucket int64
		var point SeriesPoint
		if err := rows.Scan(&bucket, &point.Requests, &point.Input, &point.Cached, &point.Output); err != nil {
			return nil, err
		}
		point.TS = time.Unix(bucket, 0).UTC()
		point.Tokens = point.Input + point.Output
		points[bucket] = &point
		order = append(order, bucket)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	srows, err := s.db.QueryContext(ctx,
		`SELECT (ts/3600)*3600 AS bucket, used_5h, used_week FROM budget_samples
		 WHERE key_id=? AND ts>=? AND ts<? ORDER BY ts`, keyID, since.Unix(), until.Unix())
	if err != nil {
		return nil, err
	}
	defer srows.Close()
	for srows.Next() {
		var bucket int64
		var u5, uw float64
		if err := srows.Scan(&bucket, &u5, &uw); err != nil {
			return nil, err
		}
		p, ok := points[bucket]
		if !ok {
			p = &SeriesPoint{TS: time.Unix(bucket, 0).UTC()}
			points[bucket] = p
			order = append(order, bucket)
		}
		p.Used5h = u5
		p.UsedWeek = uw
	}
	out := make([]SeriesPoint, 0, len(order))
	for _, b := range order {
		out = append(out, *points[b])
	}
	return out, srows.Err()
}

// ---------- настройки ----------

// GetSetting читает значение настройки.
func (s *Store) GetSetting(ctx context.Context, key string) (string, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key=?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return v, err
}

// SetSetting записывает настройку.
func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO settings(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`,
		key, value)
	return err
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Check делает простую проверку работоспособности базы.
func (s *Store) Check(ctx context.Context) error {
	var n int
	return s.db.QueryRowContext(ctx, `SELECT 1`).Scan(&n)
}
