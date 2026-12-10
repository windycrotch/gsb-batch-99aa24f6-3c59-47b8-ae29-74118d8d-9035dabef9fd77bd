package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	intLogger "github.com/majidgolshadi/url-shortner/internal/infrastructure/logger"
	"github.com/majidgolshadi/url-shortner/internal/infrastructure/telemetry"
	"github.com/majidgolshadi/url-shortner/internal/storage"
)

// maxTokenConflictRetry bounds defensive retries when a generated token hits a
// primary-key collision (only possible if two nodes reserve overlapping ID
// ranges). Each retry allocates a fresh token inside the open creation
// transaction; the quota slot stays reserved and is released by rollback if the
// whole operation ultimately fails.
const maxTokenConflictRetry = 3

// createTxMaxRetries bounds whole-transaction retries after InnoDB reports a
// deadlock (1213) or lock-wait timeout (1205). Under a 20-way burst against one
// brand-new customer the quota-row upsert can briefly deadlock; the victim
// transaction is rolled back by MySQL and recomputes the quota atomically on
// retry, so it still ends as either success or BudgetExceeded.
const createTxMaxRetries = 6

// lockRetryBaseBackoff scales linearly per retry attempt.
const lockRetryBaseBackoff = 10 * time.Millisecond

// isRetryableLockError reports whether err is a transient InnoDB lock conflict
// that is safe to retry with a fresh transaction.
func isRetryableLockError(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1213 || mysqlErr.Number == 1205
	}
	return false
}

type sqlRow struct {
	Token      string         `db:"token"` // primary key
	URL        string         `db:"url"`
	Headers    sql.NullString `db:"headers"`
	OgHTML     sql.NullString `db:"og_html"`
	CustomerID string         `db:"customer_id"`
}
type repository struct {
	db     *sqlx.DB
	logger *logrus.Entry

	// metrics
	queryDuration otelmetric.Float64Histogram
	queryErrors   otelmetric.Int64Counter
}

func NewRepository(db *sqlx.DB, logger *logrus.Entry) storage.Repository {
	meter := telemetry.Meter("url-shortener/storage/mysql")

	queryDuration, _ := meter.Float64Histogram("db.query.duration_ms",
		otelmetric.WithDescription("Duration of database queries in milliseconds"),
		otelmetric.WithUnit("ms"))
	queryErrors, _ := meter.Int64Counter("db.query.errors",
		otelmetric.WithDescription("Total number of database query errors"))

	return &repository{
		db:            db,
		logger:        logger,
		queryDuration: queryDuration,
		queryErrors:   queryErrors,
	}
}

// recordDuration observes query latency with the operation label.
func (r *repository) recordDuration(ctx context.Context, start time.Time, operation string) {
	r.queryDuration.Record(ctx, float64(time.Since(start).Milliseconds()), otelmetric.WithAttributes(
		attribute.String("db.operation", operation),
	))
}

// recordQueryError increments the error counter for an operation.
func (r *repository) recordQueryError(ctx context.Context, operation string) {
	r.queryErrors.Add(ctx, 1, otelmetric.WithAttributes(
		attribute.String("db.operation", operation),
	))
}

// ensureCaseSensitiveColumn converts a VARCHAR column to utf8mb4_bin when its
// current collation is case-insensitive. It is a no-op when the column is
// already binary/case-sensitive or the table/column does not exist yet (fresh
// schemas created by docker/mysql/init.sql already declare utf8mb4_bin).
func (r *repository) ensureCaseSensitiveColumn(ctx context.Context, table, column string) error {
	var collation sql.NullString
	var maxLength sql.NullInt64
	row := r.db.QueryRowxContext(ctx,
		`SELECT COLLATION_NAME, CHARACTER_MAXIMUM_LENGTH
		 FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?;`,
		table, column)
	if err := row.Scan(&collation, &maxLength); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil // table/column not created yet
		}
		return err
	}
	if !collation.Valid {
		return nil
	}
	lower := strings.ToLower(collation.String)
	if strings.Contains(lower, "_bin") || strings.HasSuffix(lower, "_cs") {
		return nil
	}
	length := int64(100)
	if maxLength.Valid && maxLength.Int64 > 0 {
		length = maxLength.Int64
	}
	alter := fmt.Sprintf(
		"ALTER TABLE `%s` MODIFY `%s` VARCHAR(%d) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;",
		table, column, length)
	if _, err := r.db.ExecContext(ctx, alter); err != nil {
		return err
	}
	r.logger.WithFields(logrus.Fields{
		"table":     table,
		"column":    column,
		"collation": collation.String,
	}).Info("migrated token column to case-sensitive utf8mb4_bin collation")
	return nil
}

// EnsureSchema creates the per-customer quota counter table and reconciles the
// counters with the actual rows in url_token. It is idempotent and safe to run
// on a database provisioned from docker/mysql/init.sql or from an older schema.
func (r *repository) EnsureSchema(ctx context.Context) error {
	ctx, span := telemetry.Tracer("url-shortener/storage/mysql").Start(ctx, "Repository.EnsureSchema")
	defer span.End()

	start := time.Now()
	log := intLogger.WithContext(ctx, r.logger).WithField("operation", "ensure_schema")

	span.SetAttributes(
		attribute.String("db.system", "mysql"),
		attribute.String("db.table", "customer_usage"),
	)

	// The base62 token and the random auth token are case-sensitive strings.
	// Databases created from the old schema may have inherited a
	// case-insensitive default collation (utf8mb4_0900_ai_ci /
	// utf8mb4_unicode_ci), whose unique keys would collapse e.g. Q2A and Q2a
	// into one entry and cause spurious duplicate-key failures. Migrate once.
	if err := r.ensureCaseSensitiveColumn(ctx, "url_token", "token"); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to migrate token collation")
		log.WithError(err).Error("failed to ensure case-sensitive url_token.token collation")
		return err
	}
	if err := r.ensureCaseSensitiveColumn(ctx, "customer", "auth_token"); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to migrate auth_token collation")
		log.WithError(err).Error("failed to ensure case-sensitive customer.auth_token collation")
		return err
	}

	const createTable = `CREATE TABLE IF NOT EXISTS ` + "`customer_usage`" + ` (
	    ` + "`customer_id`" + ` VARCHAR(36) NOT NULL,
	    ` + "`used`" + ` INT UNSIGNED NOT NULL DEFAULT 0,
	    PRIMARY KEY (` + "`customer_id`" + `)
	) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;`

	if _, err := r.db.ExecContext(ctx, createTable); err != nil {
		r.recordQueryError(ctx, "ENSURE_SCHEMA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to create customer_usage table")
		log.WithError(err).Error("failed to create customer_usage table")
		return err
	}

	// Provision counter rows for every registered customer and for customers that
	// already own URLs. The registration path creates the row as well; seeding
	// here covers pre-existing databases so the hot creation path only updates a
	// single existing row lock.
	const seedCustomers = `INSERT IGNORE INTO customer_usage (customer_id, used)
		SELECT id, 0 FROM customer;`
	if _, err := r.db.ExecContext(ctx, seedCustomers); err != nil {
		r.recordQueryError(ctx, "ENSURE_SCHEMA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to seed customer_usage rows from customer")
		log.WithError(err).Error("failed to seed customer_usage rows from customer")
		return err
	}

	// Create counter rows for customers that already own URLs.
	const seedRows = `INSERT IGNORE INTO customer_usage (customer_id, used)
		SELECT customer_id, 0 FROM url_token WHERE customer_id <> '' GROUP BY customer_id;`
	if _, err := r.db.ExecContext(ctx, seedRows); err != nil {
		r.recordQueryError(ctx, "ENSURE_SCHEMA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to seed customer_usage rows")
		log.WithError(err).Error("failed to seed customer_usage rows")
		return err
	}

	// Make every counter match reality (idempotent reconciliation).
	const reconcile = `UPDATE customer_usage cu
		JOIN (SELECT customer_id, COUNT(*) AS cnt FROM url_token
		      WHERE customer_id <> '' GROUP BY customer_id) s
		  ON s.customer_id = cu.customer_id
		SET cu.used = s.cnt;`
	if _, err := r.db.ExecContext(ctx, reconcile); err != nil {
		r.recordQueryError(ctx, "ENSURE_SCHEMA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to reconcile customer_usage counters")
		log.WithError(err).Error("failed to reconcile customer_usage counters")
		return err
	}

	// Counter rows whose URLs were all deleted must read zero.
	const zeroOrphans = `UPDATE customer_usage cu
		LEFT JOIN (SELECT DISTINCT customer_id FROM url_token WHERE customer_id <> '') s
		  ON s.customer_id = cu.customer_id
		SET cu.used = 0 WHERE s.customer_id IS NULL;`
	if _, err := r.db.ExecContext(ctx, zeroOrphans); err != nil {
		r.recordQueryError(ctx, "ENSURE_SCHEMA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to reset orphaned customer_usage rows")
		log.WithError(err).Error("failed to reset orphaned customer_usage rows")
		return err
	}

	r.recordDuration(ctx, start, "ENSURE_SCHEMA")
	span.SetStatus(codes.Ok, "quota schema ensured and reconciled")
	log.Info("customer quota schema ensured")
	return nil
}

// CreateWithinQuota reserves a quota slot and inserts the URL inside a single
// transaction, retrying transient InnoDB lock conflicts with a fresh
// transaction. The quota decision is always recomputed inside the retried
// transaction, so retries cannot over-commit.
func (r *repository) CreateWithinQuota(ctx context.Context, customerID, targetURL string, headers map[string]string, budget int, alloc storage.TokenAllocator) (string, error) {
	var lastErr error
	for attempt := 0; attempt < createTxMaxRetries; attempt++ {
		tok, err := r.createWithinQuotaOnce(ctx, customerID, targetURL, headers, budget, alloc)
		if err == nil {
			return tok, nil
		}
		lastErr = err
		if !isRetryableLockError(err) {
			return "", err
		}

		r.logger.WithError(err).WithFields(logrus.Fields{
			"customer_id": customerID,
			"attempt":     attempt + 1,
		}).Warn("creation transaction hit a deadlock/lock-wait; retrying")

		backoff := lockRetryBaseBackoff * time.Duration(attempt+1)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(backoff):
		}
	}

	return "", fmt.Errorf("create within quota failed after %d lock retries: %w", createTxMaxRetries, lastErr)
}

// createWithinQuotaOnce runs one quota-reservation + insert transaction.
func (r *repository) createWithinQuotaOnce(ctx context.Context, customerID, targetURL string, headers map[string]string, budget int, alloc storage.TokenAllocator) (string, error) {
	ctx, span := telemetry.Tracer("url-shortener/storage/mysql").Start(ctx, "Repository.CreateWithinQuota")
	defer span.End()

	start := time.Now()
	log := intLogger.WithContext(ctx, r.logger).WithFields(logrus.Fields{
		"operation":   "create_within_quota",
		"customer_id": customerID,
	})

	span.SetAttributes(
		attribute.String("db.system", "mysql"),
		attribute.String("db.operation", "INSERT"),
		attribute.String("db.table", "url_token"),
		attribute.Int("customer.budget", budget),
	)

	var headersJSON []byte
	if len(headers) > 0 {
		var marshalErr error
		headersJSON, marshalErr = json.Marshal(headers)
		if marshalErr != nil {
			span.RecordError(marshalErr)
			span.SetStatus(codes.Error, "failed to marshal headers")
			log.WithError(marshalErr).Error("failed to marshal headers")
			return "", marshalErr
		}
	}

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		r.recordQueryError(ctx, "BEGIN_TX")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to begin transaction")
		log.WithError(err).Error("failed to begin creation transaction")
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	// Atomic quota reservation. The customer_usage row is provisioned at
	// registration and reconciled at startup, so the hot path only updates an
	// existing row: InnoDB takes its exclusive row lock here, serializing all
	// concurrent creates for the same customer. The conditional predicate
	// (`used < budget`) means exactly `budget` increments can succeed; every
	// other request gets affected == 0 and BudgetExceededErr with no insert and
	// no token allocation.
	res, err := tx.ExecContext(ctx,
		`UPDATE customer_usage SET used = used + 1 WHERE customer_id = ? AND used < ?;`,
		customerID, budget)
	if err != nil {
		r.recordQueryError(ctx, "RESERVE_QUOTA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to reserve customer quota")
		log.WithError(err).Error("failed to reserve customer quota")
		return "", err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		r.recordQueryError(ctx, "RESERVE_QUOTA")
		span.RecordError(err)
		log.WithError(err).Error("failed to read quota reservation result")
		return "", err
	}
	if affected == 0 {
		r.recordDuration(ctx, start, "CREATE_WITHIN_QUOTA")
		span.SetStatus(codes.Error, "budget exceeded")
		log.WithField("budget", budget).Warn("customer has reached URL budget limit")
		return "", intErr.BudgetExceededErr
	}

	// The slot is reserved. Allocate the token only now, so quota rejections
	// never consume an ID. Retry on the theoretical duplicate-token collision.
	var lastConflict error
	for attempt := 0; attempt < maxTokenConflictRetry; attempt++ {
		tok, allocErr := alloc(ctx)
		if allocErr != nil {
			r.recordQueryError(ctx, "ALLOCATE_TOKEN")
			span.RecordError(allocErr)
			span.SetStatus(codes.Error, "failed to allocate token")
			log.WithError(allocErr).Error("failed to allocate token")
			return "", fmt.Errorf("allocating short token: %w", allocErr)
		}

		_, insertErr := tx.ExecContext(ctx,
			`INSERT INTO url_token (token, url, headers, customer_id) VALUES (?, ?, ?, ?);`,
			tok, targetURL, headersJSON, customerID)
		if insertErr == nil {
			if commitErr := tx.Commit(); commitErr != nil {
				r.recordQueryError(ctx, "COMMIT")
				span.RecordError(commitErr)
				span.SetStatus(codes.Error, "failed to commit creation transaction")
				log.WithError(commitErr).Error("failed to commit creation transaction")
				return "", commitErr
			}

			r.recordDuration(ctx, start, "CREATE_WITHIN_QUOTA")
			span.SetAttributes(attribute.String("url.token", tok))
			span.SetStatus(codes.Ok, "URL created within quota")
			log.WithField("token", tok).Debug("URL created within quota")
			return tok, nil
		}

		translatedErr := translateMysqlError(insertErr)
		if !errors.Is(translatedErr, intErr.RepositoryDuplicateTokenErr) {
			r.recordQueryError(ctx, "INSERT")
			span.RecordError(translatedErr)
			span.SetStatus(codes.Error, "failed to save URL")
			log.WithError(translatedErr).Error("failed to save URL to database")
			return "", translatedErr
		}

		lastConflict = translatedErr
		log.WithFields(logrus.Fields{
			"retry":        attempt + 1,
			"token":        tok,
			"insert_error": insertErr.Error(),
		}).Warn("duplicate token conflict, allocating a new token")
	}

	r.recordQueryError(ctx, "INSERT")
	span.RecordError(lastConflict)
	span.SetStatus(codes.Error, "max token conflict retries exceeded")
	log.WithError(lastConflict).Error("failed to create URL after max token retries")
	return "", fmt.Errorf("failed to create URL after %d token retries: %w", maxTokenConflictRetry, lastConflict)
}

// Delete removes a shortened URL and releases its quota slot in one transaction.
//
// Lock order matches CreateWithinQuota (customer_usage row first, then the
// url_token row), so concurrent create/delete for the same customer serialize
// on the quota counter without a lock-order cycle. The customer id is read with
// a non-locking select first; the subsequent DELETE reports 0 rows when the
// token is already gone, in which case the quota decrement is rolled back too.
func (r *repository) Delete(ctx context.Context, token string) error {
	ctx, span := telemetry.Tracer("url-shortener/storage/mysql").Start(ctx, "Repository.Delete")
	defer span.End()

	start := time.Now()
	log := intLogger.WithContext(ctx, r.logger).WithFields(logrus.Fields{
		"operation": "delete",
		"token":     token,
	})

	span.SetAttributes(
		attribute.String("db.system", "mysql"),
		attribute.String("db.operation", "DELETE"),
		attribute.String("db.table", "url_token"),
	)

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		r.recordQueryError(ctx, "BEGIN_TX")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to begin transaction")
		log.WithError(err).Error("failed to begin delete transaction")
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Resolve the owner without locking yet.
	var customerID string
	err = tx.GetContext(ctx, &customerID,
		`SELECT customer_id FROM url_token WHERE token = ?;`, token)
	if errors.Is(err, sql.ErrNoRows) {
		r.recordDuration(ctx, start, "DELETE")
		span.SetStatus(codes.Ok, "URL not found")
		log.Debug("URL to delete does not exist")
		return intErr.URLNotFoundErr
	}
	if err != nil {
		r.recordQueryError(ctx, "SELECT")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to read URL for deletion")
		log.WithError(err).Error("failed to read URL for deletion")
		return err
	}

	// Acquire the quota anchor first (consistent lock ordering with create) and
	// release one slot. The CASE guards unsigned underflow.
	if _, err = tx.ExecContext(ctx,
		`UPDATE customer_usage SET used = CASE WHEN used > 0 THEN used - 1 ELSE 0 END WHERE customer_id = ?;`,
		customerID); err != nil {
		r.recordQueryError(ctx, "RELEASE_QUOTA")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to release customer quota")
		log.WithError(err).Error("failed to release customer quota")
		return err
	}

	// Now remove the URL row. A 0-row result means a concurrent delete won the
	// race; returning an error rolls back the quota decrement above.
	res, err := tx.ExecContext(ctx, `DELETE FROM url_token WHERE token = ?;`, token)
	if err != nil {
		r.recordQueryError(ctx, "DELETE")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to delete URL")
		log.WithError(err).Error("failed to delete URL from database")
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		r.recordQueryError(ctx, "DELETE")
		span.RecordError(err)
		log.WithError(err).Error("failed to read delete result")
		return err
	}
	if affected == 0 {
		span.SetStatus(codes.Ok, "URL not found")
		return intErr.URLNotFoundErr
	}

	if err = tx.Commit(); err != nil {
		r.recordQueryError(ctx, "COMMIT")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to commit delete transaction")
		log.WithError(err).Error("failed to commit delete transaction")
		return err
	}

	r.recordDuration(ctx, start, "DELETE")
	span.SetStatus(codes.Ok, "URL deleted successfully")
	log.Debug("URL deleted from database successfully")
	return nil
}

func (r *repository) Fetch(ctx context.Context, token string) (*domain.URL, error) {
	ctx, span := telemetry.Tracer("url-shortener/storage/mysql").Start(ctx, "Repository.Fetch")
	defer span.End()

	start := time.Now()
	log := intLogger.WithContext(ctx, r.logger).WithFields(logrus.Fields{
		"operation": "fetch",
		"token":     token,
	})

	span.SetAttributes(
		attribute.String("db.system", "mysql"),
		attribute.String("db.operation", "SELECT"),
		attribute.String("db.table", "url_token"),
	)

	log.Debug("fetching URL from database")

	row := sqlRow{}
	err := r.db.GetContext(ctx, &row, `SELECT token, url, headers, og_html, customer_id FROM url_token WHERE token = ?;`, token)

	if errors.Is(err, sql.ErrNoRows) {
		r.recordDuration(ctx, start, "SELECT")
		span.SetStatus(codes.Ok, "URL not found")
		log.Debug("URL not found in database")
		return nil, intErr.URLNotFoundErr
	}
	if err != nil {
		r.recordQueryError(ctx, "SELECT")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to fetch URL")
		log.WithError(err).Error("failed to fetch URL from database")
		return nil, err
	}

	var headers map[string]string
	if row.Headers.Valid && row.Headers.String != "" {
		if unmarshalErr := json.Unmarshal([]byte(row.Headers.String), &headers); unmarshalErr != nil {
			span.RecordError(unmarshalErr)
			span.SetStatus(codes.Error, "failed to unmarshal headers")
			log.WithError(unmarshalErr).Error("failed to unmarshal headers from database")
			return nil, unmarshalErr
		}
	}

	r.recordDuration(ctx, start, "SELECT")
	span.SetStatus(codes.Ok, "URL fetched successfully")
	log.Debug("URL fetched from database successfully")
	var ogHTML string
	if row.OgHTML.Valid {
		ogHTML = row.OgHTML.String
	}

	return &domain.URL{
		Path:       row.URL,
		Token:      row.Token,
		Headers:    headers,
		OgHTML:     ogHTML,
		CustomerID: row.CustomerID,
	}, nil
}

// UpdateOgHTML writes OG metadata only for a URL that still exists. The row is
// locked with FOR UPDATE inside a transaction, so it is mutually exclusive with
// Delete's row lock: if deletion commits first the SELECT finds no row and
// returns URLNotFoundErr, and no preview is ever written for a deleted link.
func (r *repository) UpdateOgHTML(ctx context.Context, token string, ogHTML string) error {
	ctx, span := telemetry.Tracer("url-shortener/storage/mysql").Start(ctx, "Repository.UpdateOgHTML")
	defer span.End()

	start := time.Now()
	log := intLogger.WithContext(ctx, r.logger).WithFields(logrus.Fields{
		"operation": "update_og_html",
		"token":     token,
	})

	span.SetAttributes(
		attribute.String("db.system", "mysql"),
		attribute.String("db.operation", "UPDATE"),
		attribute.String("db.table", "url_token"),
	)

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		r.recordQueryError(ctx, "BEGIN_TX")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to begin transaction")
		log.WithError(err).Error("failed to begin OG update transaction")
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var existingToken string
	err = tx.GetContext(ctx, &existingToken, `SELECT token FROM url_token WHERE token = ? FOR UPDATE;`, token)
	if errors.Is(err, sql.ErrNoRows) {
		r.recordDuration(ctx, start, "UPDATE_OG_HTML")
		span.SetStatus(codes.Ok, "URL not found")
		log.Debug("URL was deleted before OG metadata could be stored; skipping write")
		return intErr.URLNotFoundErr
	}
	if err != nil {
		r.recordQueryError(ctx, "SELECT")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to lock URL for OG update")
		log.WithError(err).Error("failed to lock URL for OG update")
		return err
	}

	if _, err = tx.ExecContext(ctx, `UPDATE url_token SET og_html = ? WHERE token = ?;`, ogHTML, token); err != nil {
		r.recordQueryError(ctx, "UPDATE")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to update OG HTML")
		log.WithError(err).Error("failed to update OG HTML in database")
		return err
	}

	if err = tx.Commit(); err != nil {
		r.recordQueryError(ctx, "COMMIT")
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to commit OG update")
		log.WithError(err).Error("failed to commit OG update")
		return err
	}

	r.recordDuration(ctx, start, "UPDATE_OG_HTML")
	span.SetStatus(codes.Ok, "OG HTML updated successfully")
	log.Debug("OG HTML updated in database successfully")
	return nil
}

func (r *repository) HealthCheck(ctx context.Context) (bool, interface{}) {
	err := r.db.PingContext(ctx)

	if err != nil {
		return false, struct {
			Status   bool
			ErrorMsg string
		}{
			Status:   false,
			ErrorMsg: err.Error(),
		}
	}

	return true, struct {
		Status bool
	}{
		Status: true,
	}
}
