package db

import (
	"fmt"
	"log"
	"time"

	"github.com/jmoiron/sqlx"
)

const (
	dbUrlFmt string = "postgres://%s:%s@%s:%d/%s?sslmode=disable"

	// ConnectMaxAttempts bounds how many times OpenWithRetry tries to
	// establish a connection before giving up. 0 means "retry forever".
	ConnectMaxAttempts = 0
	connectBaseDelay   = 200 * time.Millisecond
	connectMaxDelay    = 10 * time.Second
)

type Handle interface {
	sqlx.Queryer
	sqlx.Execer
	sqlx.Preparer

	Rebind(string) string
}

type PostgresDBConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
}

func (c *PostgresDBConfig) Url() string {
	return fmt.Sprintf(dbUrlFmt, c.User, c.Password, c.Host, c.Port, c.Database)
}

func NewPostgresDb(config PostgresDBConfig) (*sqlx.DB, error) {
	conn, err := sqlx.Open("postgres", config.Url())
	if err != nil {
		return nil, err
	}
	if err = conn.Ping(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	// database/sql keeps a pool of underlying connections and re-dials
	// transparently; the only thing the pool needs is confirmation that it
	// is allowed to keep trying after a failure.
	conn.SetMaxOpenConns(25)
	conn.SetMaxIdleConns(5)
	conn.SetConnMaxLifetime(time.Hour)

	return conn, nil
}

// OpenWithRetry opens a database handle and keeps pinging until the database
// becomes reachable or maxAttempts consecutive attempts fail. A maxAttempts
// of zero retries forever, which lets a service start before its database and
// recover on its own instead of exiting fatally.
func OpenWithRetry(config PostgresDBConfig, maxAttempts int) (*sqlx.DB, error) {
	var lastErr error
	delay := connectBaseDelay

	for attempt := 1; maxAttempts == 0 || attempt <= maxAttempts; attempt++ {
		conn, err := NewPostgresDb(config)
		if err == nil {
			if attempt > 1 {
				log.Printf("db: connection restored after %d attempts", attempt)
			}
			return conn, nil
		}

		lastErr = err
		log.Printf("db: connection attempt %d failed: %s (retrying in %s)", attempt, err, delay)
		time.Sleep(delay)

		delay *= 2
		if delay > connectMaxDelay {
			delay = connectMaxDelay
		}
	}

	return nil, fmt.Errorf("db: could not connect after %d attempts: %w", maxAttempts, lastErr)
}

// Ping retries Ping until it succeeds or maxAttempts is reached. It is used
// to verify that an already-open pool has recovered after an outage.
func Ping(db *sqlx.DB, maxAttempts int) error {
	var lastErr error
	delay := connectBaseDelay

	for attempt := 1; maxAttempts == 0 || attempt <= maxAttempts; attempt++ {
		if err := db.Ping(); err == nil {
			return nil
		} else {
			lastErr = err
			log.Printf("db: ping attempt %d failed: %s", attempt, err)
		}
		time.Sleep(delay)

		delay *= 2
		if delay > connectMaxDelay {
			delay = connectMaxDelay
		}
	}

	return fmt.Errorf("db: ping failed after %d attempts: %w", maxAttempts, lastErr)
}
