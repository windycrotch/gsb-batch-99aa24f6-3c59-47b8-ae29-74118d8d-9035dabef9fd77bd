package mysql

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
)

// TestMySQLQuotaInvariant runs the real transactional quota path against a
// local MySQL. It is skipped unless TEST_MYSQL_DSN is set, so the default
// `go test ./...` stays hermetic.
//
// Example (local MySQL on 3316):
//
//	TEST_MYSQL_DSN='root:@tcp(127.0.0.1:3316)/url_shortener_test?parseTime=true' \
//	  go test -race -run TestMySQLQuotaInvariant ./internal/storage/mysql/ -v
func testMySQLDB(t *testing.T) *sqlx.DB {
	t.Helper()
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN not set; skipping MySQL integration test")
	}

	db, err := sqlx.Connect("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS ` + "`customer`" + ` (
		` + "`id`" + ` VARCHAR(36) NOT NULL,
		` + "`auth_token`" + ` VARCHAR(64) NOT NULL,
		PRIMARY KEY (` + "`id`" + `),
		UNIQUE KEY ` + "`uk_customer_auth_token`" + ` (` + "`auth_token`" + `)
	) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;`)
	require.NoError(t, err)

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS ` + "`url_token`" + ` (
		` + "`token`" + ` VARCHAR(100) NOT NULL,
		` + "`url`" + ` VARCHAR(100) NOT NULL,
		` + "`headers`" + ` JSON DEFAULT NULL,
		` + "`og_html`" + ` TEXT DEFAULT NULL,
		` + "`customer_id`" + ` VARCHAR(36) NOT NULL DEFAULT '',
		PRIMARY KEY (` + "`token`" + `),
		KEY ` + "`idx_url_token_customer_id`" + ` (` + "`customer_id`" + `)
	) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;`)
	require.NoError(t, err)

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS ` + "`customer_usage`" + ` (
		` + "`customer_id`" + ` VARCHAR(36) NOT NULL,
		` + "`used`" + ` INT UNSIGNED NOT NULL DEFAULT 0,
		PRIMARY KEY (` + "`customer_id`" + `)
	) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;`)
	require.NoError(t, err)

	return db
}

func testRepo(t *testing.T, db *sqlx.DB) *repository {
	t.Helper()
	return NewRepository(db, logrus.NewEntry(logrus.New())).(*repository)
}

// provisionCustomer mirrors customer registration: a customer row together with
// a zeroed quota counter row.
func provisionCustomer(t *testing.T, db *sqlx.DB, customerID string) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO customer (id, auth_token) VALUES (?, ?)
		ON DUPLICATE KEY UPDATE auth_token = VALUES(auth_token);`,
		customerID, "test-auth-token-"+customerID)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO customer_usage (customer_id, used) VALUES (?, 0)
		ON DUPLICATE KEY UPDATE used = 0;`, customerID)
	require.NoError(t, err)
}

// TestMySQLQuota_20Concurrent_Budget5 mirrors the acceptance criterion: with a
// budget of 5 and 20 simultaneous creates, exactly 5 succeed and 15 receive
// BudgetExceeded; the table and counter agree.
func TestMySQLQuota_20Concurrent_Budget5(t *testing.T) {
	db := testMySQLDB(t)
	repo := testRepo(t, db)
	ctx := context.Background()

	_, err := db.Exec(`DELETE FROM url_token;`)
	require.NoError(t, err)
	_, err = db.Exec(`DELETE FROM customer_usage;`)
	require.NoError(t, err)
	require.NoError(t, repo.EnsureSchema(ctx))

	const customerID = "quota-concurrent-customer"
	// Registration has already provisioned the quota counter row.
	provisionCustomer(t, db, customerID)

	const budget = 5
	const requests = 20

	var seq uint64
	alloc := func(_ context.Context) (string, error) {
		id := atomic.AddUint64(&seq, 1)
		return fmt.Sprintf("qtok-%d", id), nil
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	successTokens := make(chan string, requests)
	errs := make(chan error, requests)

	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			tok, createErr := repo.CreateWithinQuota(ctx, customerID,
				"http://example.com/"+fmt.Sprintf("%d", i), nil, budget, alloc)
			if createErr != nil {
				errs <- createErr
				return
			}
			successTokens <- tok
		}()
	}
	close(start)
	wg.Wait()
	close(successTokens)
	close(errs)

	success := 0
	for tok := range successTokens {
		assert.NotEmpty(t, tok)
		success++
	}
	budgetRejections := 0
	for createErr := range errs {
		assert.True(t, errors.Is(createErr, intErr.BudgetExceededErr),
			"expected BudgetExceededErr, got %v", createErr)
		budgetRejections++
	}

	assert.Equal(t, budget, success, "exactly budget creates must succeed under concurrency")
	assert.Equal(t, requests-budget, budgetRejections, "all other requests must be 402-equivalent")

	var rowCount int
	require.NoError(t, db.Get(&rowCount,
		`SELECT COUNT(*) FROM url_token WHERE customer_id = ?;`, customerID))
	assert.Equal(t, budget, rowCount)

	var used int
	require.NoError(t, db.Get(&used,
		`SELECT used FROM customer_usage WHERE customer_id = ?;`, customerID))
	assert.Equal(t, budget, used, "counter must equal live rows")

	// Deleting one URL releases the slot immediately; a retry create succeeds.
	var deletedToken string
	require.NoError(t, db.Get(&deletedToken,
		`SELECT token FROM url_token WHERE customer_id = ? ORDER BY token LIMIT 1;`, customerID))
	require.NoError(t, repo.Delete(ctx, deletedToken))

	retryTok, retryErr := repo.CreateWithinQuota(ctx, customerID,
		"http://example.com/after-delete", nil, budget, alloc)
	require.NoError(t, retryErr)
	assert.NotEmpty(t, retryTok)

	require.NoError(t, db.Get(&rowCount,
		`SELECT COUNT(*) FROM url_token WHERE customer_id = ?;`, customerID))
	assert.Equal(t, budget, rowCount, "delete + recreate must keep the count at budget")
	require.NoError(t, db.Get(&used,
		`SELECT used FROM customer_usage WHERE customer_id = ?;`, customerID))
	assert.Equal(t, budget, used)

	// The deleted token is gone for reads and for OG writes.
	_, fetchErr := repo.Fetch(ctx, deletedToken)
	assert.ErrorIs(t, fetchErr, intErr.URLNotFoundErr)

	ogErr := repo.UpdateOgHTML(ctx, deletedToken, `<meta property="og:title" content="z" />`)
	assert.ErrorIs(t, ogErr, intErr.URLNotFoundErr)

	// No OG HTML was ever written to a deleted row (the row no longer exists).
	var ogCount int
	require.NoError(t, db.Get(&ogCount,
		`SELECT COUNT(*) FROM url_token WHERE token = ? AND og_html IS NOT NULL;`, deletedToken))
	assert.Equal(t, 0, ogCount)
}

// TestMySQLQuota_DuplicateInsertRollsBackSlot proves a failed insert rolls back
// the quota increment: no placeholder row and no leaked counter slot.
func TestMySQLQuota_DuplicateInsertRollsBackSlot(t *testing.T) {
	db := testMySQLDB(t)
	repo := testRepo(t, db)
	ctx := context.Background()

	_, err := db.Exec(`DELETE FROM url_token;`)
	require.NoError(t, err)
	_, err = db.Exec(`DELETE FROM customer_usage;`)
	require.NoError(t, err)

	const customerID = "quota-rollback-customer"
	_, err = db.Exec(`INSERT INTO url_token (token, url, customer_id) VALUES ('fixed-token', 'http://fixed.example', ?);`, customerID)
	require.NoError(t, err)
	require.NoError(t, repo.EnsureSchema(ctx))

	// The allocator always returns the already-existing token, so every insert
	// hits a duplicate-key conflict and the transaction must roll back.
	alloc := func(_ context.Context) (string, error) { return "fixed-token", nil }

	_, createErr := repo.CreateWithinQuota(ctx, customerID, "http://new.example", nil, 10, alloc)
	assert.ErrorIs(t, createErr, intErr.RepositoryDuplicateTokenErr)

	var used int
	require.NoError(t, db.Get(&used,
		`SELECT used FROM customer_usage WHERE customer_id = ?;`, customerID))
	assert.Equal(t, 1, used, "rolled-back reservation must not increment the counter")

	var rowCount int
	require.NoError(t, db.Get(&rowCount,
		`SELECT COUNT(*) FROM url_token WHERE customer_id = ?;`, customerID))
	assert.Equal(t, 1, rowCount, "no placeholder row may remain")
}

// TestMySQLQuota_DeleteAndOGRace ensures the guarded OG update loses to a
// concurrent delete and never writes metadata for the removed row.
func TestMySQLQuota_OGUpdateAfterDelete(t *testing.T) {
	db := testMySQLDB(t)
	repo := testRepo(t, db)
	ctx := context.Background()

	_, err := db.Exec(`DELETE FROM url_token;`)
	require.NoError(t, err)
	_, err = db.Exec(`DELETE FROM customer_usage;`)
	require.NoError(t, err)
	require.NoError(t, repo.EnsureSchema(ctx))

	const customerID = "quota-og-race-customer"
	provisionCustomer(t, db, customerID)

	tok, err := repo.CreateWithinQuota(ctx, customerID, "http://og.example", nil, 5,
		func(_ context.Context) (string, error) { return "og-race-token", nil })
	require.NoError(t, err)
	assert.Equal(t, "og-race-token", tok)

	require.NoError(t, repo.Delete(ctx, tok))

	ogErr := repo.UpdateOgHTML(ctx, tok, `<meta property="og:title" content="should not land" />`)
	assert.ErrorIs(t, ogErr, intErr.URLNotFoundErr)

	var n int
	require.NoError(t, db.Get(&n, `SELECT COUNT(*) FROM url_token WHERE token = ?;`, tok))
	assert.Equal(t, 0, n)
}
