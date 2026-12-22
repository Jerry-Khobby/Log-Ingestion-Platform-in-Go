package config

import (
	"fmt"
	"io"
	"os"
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
	InsertStrategy   string // "copy" or "unnest"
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
		if cfg.InsertStrategy != "copy" && cfg.InsertStrategy != "unnest" {
			return Config{}, fmt.Errorf("INSERT_STRATEGY must be copy or unnest, got %q", cfg.InsertStrategy)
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
