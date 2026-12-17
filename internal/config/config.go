package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds every setting the server needs.
type Config struct {
	Port           string
	QueueCapacity  int
	WorkerCount    int
	EnqueueTimeout time.Duration
	BatchSize      int
	FlushInterval  time.Duration
	DataDir        string
}

// Load reads settings from environment variables, using defaults when unset.
func Load() (Config, error) {
	var cfg Config
	var err error

	cfg.Port = getString("APP_PORT", "8080")
	cfg.DataDir = getString("DATA_DIR", "data")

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

	if cfg.QueueCapacity < 1 || cfg.WorkerCount < 1 || cfg.BatchSize < 1 {
		return Config{}, fmt.Errorf("QUEUE_CAPACITY, WORKER_COUNT and BATCH_SIZE must be at least 1")
	}
	if cfg.FlushInterval <= 0 {
		return Config{}, fmt.Errorf("FLUSH_INTERVAL must be greater than zero")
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