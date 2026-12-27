package config

import (
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logging"
)

// Config holds every setting the server needs.
type Config struct {
	Port           string
	LogFormat      string // json or text
	LogLevel       string // debug, info, warn or error
	QueueCapacity  int
	WorkerCount    int
	EnqueueTimeout time.Duration
	BatchSize      int
	FlushInterval  time.Duration
	DataDir        string

	MaxBodyBytes     int
	MaxMessageBytes  int
	MaxMetadataBytes int
	MaxBulkEvents    int

	// APIKeys maps a client's name to its key. Empty means auth is off.
	APIKeys        map[string]string
	RateLimitRPS   float64 // requests per second per key
	RateLimitBurst int

	MaxAttempts    int // tries per database write, including the first
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	DBWriteTimeout time.Duration

	// FailedBatchCapacity is how many failed batches the API can list.
	FailedBatchCapacity int

	// ShutdownDelay keeps the server answering, but not ready, before it stops.
	ShutdownDelay time.Duration

	// Storage is where batches are saved: "file" (JSONL in DataDir) or "postgres".
	Storage          string
	DatabaseURL      string
	DBMaxConnections int
	InsertStrategy   string // "copy" (the default), "unnest", "row" or "copy-direct"
}

// Load reads settings from environment variables, using defaults when unset.
func Load() (Config, error) {
	var cfg Config
	var err error

	cfg.Port = getString("APP_PORT", "8080")
	cfg.LogFormat = strings.ToLower(getString("LOG_FORMAT", "json"))
	cfg.LogLevel = strings.ToLower(getString("LOG_LEVEL", "info"))
	if _, err := logging.New(io.Discard, cfg.LogFormat, cfg.LogLevel); err != nil {
		return Config{}, fmt.Errorf("LOG_FORMAT or LOG_LEVEL: %w", err)
	}
	cfg.DataDir = getString("DATA_DIR", "data")
	cfg.Storage = getString("STORAGE", "file")
	cfg.DatabaseURL = getString("DATABASE_URL", "")
	cfg.InsertStrategy = getString("INSERT_STRATEGY", "copy")

	if cfg.QueueCapacity, err = getInt("QUEUE_CAPACITY", 10000); err != nil {
		return Config{}, err
	}
	if cfg.WorkerCount, err = getInt("WORKER_COUNT", 4); err != nil {
		return Config{}, err
	}
	if cfg.EnqueueTimeout, err = getDuration("ENQUEUE_TIMEOUT", 250*time.Millisecond); err != nil {
		return Config{}, err
	}

	if cfg.BatchSize, err = getInt("BATCH_SIZE", 500); err != nil {
		return Config{}, err
	}
	if cfg.FlushInterval, err = getDuration("FLUSH_INTERVAL", 5*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.MaxAttempts, err = getInt("MAX_ATTEMPTS", 4); err != nil {
		return Config{}, err
	}
	if cfg.RetryBaseDelay, err = getDuration("RETRY_BASE_DELAY", 200*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.RetryMaxDelay, err = getDuration("RETRY_MAX_DELAY", 5*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.DBWriteTimeout, err = getDuration("DB_WRITE_TIMEOUT", 10*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.MaxBodyBytes, err = getInt("MAX_BODY_BYTES", 1<<20); err != nil {
		return Config{}, err
	}
	if cfg.MaxMessageBytes, err = getInt("MAX_MESSAGE_BYTES", 8<<10); err != nil {
		return Config{}, err
	}
	if cfg.MaxMetadataBytes, err = getInt("MAX_METADATA_BYTES", 16<<10); err != nil {
		return Config{}, err
	}
	if cfg.MaxBulkEvents, err = getInt("MAX_BULK_EVENTS", 1000); err != nil {
		return Config{}, err
	}
	if cfg.APIKeys, err = parseAPIKeys(os.Getenv("API_KEYS")); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitRPS, err = getFloat("RATE_LIMIT_RPS", 100); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitBurst, err = getInt("RATE_LIMIT_BURST", 200); err != nil {
		return Config{}, err
	}
	if cfg.FailedBatchCapacity, err = getInt("FAILED_BATCH_CAPACITY", 100); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownDelay, err = getDuration("SHUTDOWN_DELAY", 0); err != nil {
		return Config{}, err
	}
	if cfg.DBMaxConnections, err = getInt("DB_MAX_CONNECTIONS", 10); err != nil {
		return Config{}, err
	}

	if cfg.QueueCapacity < 1 || cfg.WorkerCount < 1 || cfg.BatchSize < 1 {
		return Config{}, fmt.Errorf("QUEUE_CAPACITY, WORKER_COUNT and BATCH_SIZE must be at least 1")
	}
	if cfg.FlushInterval <= 0 {
		return Config{}, fmt.Errorf("FLUSH_INTERVAL must be greater than zero")
	}
	if cfg.MaxAttempts < 1 || cfg.MaxAttempts > 10 {
		return Config{}, fmt.Errorf("MAX_ATTEMPTS must be from 1 to 10")
	}
	if cfg.RetryBaseDelay <= 0 || cfg.RetryMaxDelay < cfg.RetryBaseDelay {
		return Config{}, fmt.Errorf("RETRY_BASE_DELAY must be greater than zero and at most RETRY_MAX_DELAY")
	}
	if cfg.MaxBodyBytes < 1 || cfg.MaxMessageBytes < 1 || cfg.MaxMetadataBytes < 1 {
		return Config{}, fmt.Errorf("MAX_BODY_BYTES, MAX_MESSAGE_BYTES and MAX_METADATA_BYTES must be at least 1")
	}
	if cfg.RateLimitRPS <= 0 || cfg.RateLimitBurst < 1 {
		return Config{}, fmt.Errorf("RATE_LIMIT_RPS must be greater than zero and RATE_LIMIT_BURST at least 1")
	}
	if cfg.MaxBulkEvents < 1 || cfg.MaxBulkEvents > 10000 {
		return Config{}, fmt.Errorf("MAX_BULK_EVENTS must be between 1 and 10000")
	}
	if cfg.FailedBatchCapacity < 1 {
		return Config{}, fmt.Errorf("FAILED_BATCH_CAPACITY must be at least 1")
	}
	if cfg.ShutdownDelay < 0 {
		return Config{}, fmt.Errorf("SHUTDOWN_DELAY must not be negative")
	}
	if cfg.DBWriteTimeout <= 0 {
		return Config{}, fmt.Errorf("DB_WRITE_TIMEOUT must be greater than zero")
	}

	switch cfg.Storage {
	case "file":
	case "postgres":
		if cfg.DatabaseURL == "" {
			return Config{}, fmt.Errorf("DATABASE_URL is required when STORAGE is postgres")
		}
		// Each worker holds a connection while it saves a batch.
		if cfg.DBMaxConnections < cfg.WorkerCount {
			return Config{}, fmt.Errorf("DB_MAX_CONNECTIONS (%d) must be at least WORKER_COUNT (%d)",
				cfg.DBMaxConnections, cfg.WorkerCount)
		}
		if !slices.Contains([]string{"copy", "unnest", "row", "copy-direct"}, cfg.InsertStrategy) {
			return Config{}, fmt.Errorf("INSERT_STRATEGY must be copy, unnest, row or copy-direct, got %q", cfg.InsertStrategy)
		}
	default:
		return Config{}, fmt.Errorf("STORAGE must be file or postgres, got %q", cfg.Storage)
	}
	return cfg, nil
}

func getString(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a whole number, got %q", key, v)
	}
	return n, nil
}

func getFloat(key string, fallback float64) (float64, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, fmt.Errorf("%s must be a number, got %q", key, v)
	}
	return n, nil
}

// minKeyLength keeps keys long enough that guessing one is hopeless.
const minKeyLength = 16

// parseAPIKeys reads "name:key,name:key". Errors name the client but never
// include a key, because they end up in logs.
func parseAPIKeys(s string) (map[string]string, error) {
	keys := map[string]string{}
	seen := map[string]bool{}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		name, key, ok := strings.Cut(pair, ":")
		name, key = strings.TrimSpace(name), strings.TrimSpace(key)
		switch {
		case !ok || name == "":
			return nil, fmt.Errorf("API_KEYS: each entry must look like name:key")
		case len(key) < minKeyLength:
			return nil, fmt.Errorf("API_KEYS: the key for %q must be at least %d characters", name, minKeyLength)
		case keys[name] != "":
			return nil, fmt.Errorf("API_KEYS: %q appears twice", name)
		case seen[key]:
			return nil, fmt.Errorf("API_KEYS: the key for %q is also used by another client", name)
		}
		keys[name], seen[key] = key, true
	}
	return keys, nil
}

func getDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration like 250ms or 2s, got %q", key, v)
	}
	return d, nil
}
