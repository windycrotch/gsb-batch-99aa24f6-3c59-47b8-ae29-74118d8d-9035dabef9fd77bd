package config

import (
	"os"
	"strconv"
)

var (
	DatabaseUrl      string
	AccountUrl       string
	ProductUrl       string
	BootstrapServers string

	// Connection pool bounds. Defaults are sized for the 200-concurrent
	// request target so reads are not starved waiting for a database
	// connection; they can be overridden per deployment via env vars.
	DBMaxOpenConns int
	DBMaxIdleConns int
	DBConnMaxLife  string
)

func init() {
	DatabaseUrl = os.Getenv("DATABASE_URL")
	AccountUrl = os.Getenv("ACCOUNT_SERVICE_URL")
	ProductUrl = os.Getenv("PRODUCT_SERVICE_URL")
	BootstrapServers = os.Getenv("KAFKA_BOOTSTRAP_SERVERS")

	DBMaxOpenConns = envInt("DB_MAX_OPEN_CONNS", 100)
	DBMaxIdleConns = envInt("DB_MAX_IDLE_CONNS", 25)
	DBConnMaxLife = os.Getenv("DB_CONN_MAX_LIFETIME")
	if DBConnMaxLife == "" {
		DBConnMaxLife = "30m"
	}
}

func envInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	return fallback
}
