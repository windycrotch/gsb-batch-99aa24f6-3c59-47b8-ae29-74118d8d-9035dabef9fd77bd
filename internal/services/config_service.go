package services

import (
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type ConfigService interface {
	GetHttpPort() string
	GetStorageType() string
	GetSslCertPath() string
	GetSslKeyPath() string
	GetServerDirtySeconds() int
	GetPrometheusPort() string
	IsPrometheusEnabled() bool
}

type configService struct{}

func NewConfigService() ConfigService {
	// A missing .env is not fatal: configuration can come from the process
	// environment (the evaluation harness and `go test` both rely on this),
	// and godotenv never overrides variables already present in the env.
	if err := godotenv.Load(".env"); err != nil {
		log.Default().Println("No .env file loaded; using environment variables and built-in defaults")
	}
	return &configService{}
}

func (c *configService) GetHttpPort() string {
	return normalizeAddr(c.getEnv("HTTP_PORT", "80"))
}

// GetStorageType accepts both the documented STORAGE_TYPE key and the
// misspelled STORGE key shipped in the original example file.
func (c *configService) GetStorageType() string {
	if storageType := strings.TrimSpace(c.getEnv("STORAGE_TYPE", "")); storageType != "" {
		return storageType
	}
	return c.getEnv("STORGE", "inmemory")
}

func (c *configService) GetSslCertPath() string {
	return c.getEnv("SSL_CERT", "")
}

func (c *configService) GetSslKeyPath() string {
	return c.getEnv("SSL_KEY", "")
}

// GetServerDirtySeconds is the expiry window for a room's last update.
// Non-positive or malformed values fall back to the default instead of
// producing a zero/negative TTL that would expire every room immediately.
func (c *configService) GetServerDirtySeconds() int {
	seconds := c.getEnvInt("SERVER_DIRTY_SECONDS", 60)
	if seconds <= 0 {
		log.Default().Printf("SERVER_DIRTY_SECONDS=%d is invalid; falling back to 60", seconds)
		return 60
	}
	return seconds
}

func (c *configService) GetPrometheusPort() string {
	return normalizeAddr(c.getEnv("PROMETHEUS_PORT", "8080"))
}

func (c *configService) IsPrometheusEnabled() bool {
	return strings.EqualFold(c.getEnv("PROMETHEUS_ENABLED", "false"), "true")
}

func (c *configService) getEnv(key string, fallback string) string {
	env := os.Getenv(key)
	if env != "" {
		return env
	}
	return fallback
}

func (c *configService) getEnvInt(key string, fallback int) int {
	env := os.Getenv(key)
	if env != "" {
		intEnv, err := strconv.Atoi(strings.TrimSpace(env))
		if err != nil {
			log.Default().Println("Error converting env to int", err)
			return fallback
		}
		return intEnv
	}
	return fallback
}

// normalizeAddr turns a bare port ("3000") into a listen address (":3000")
// while accepting an already-prefixed address (":3000" or "127.0.0.1:3000").
func normalizeAddr(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ":80"
	}
	if strings.HasPrefix(value, ":") || strings.Contains(value, ":") {
		return value
	}
	return ":" + value
}
