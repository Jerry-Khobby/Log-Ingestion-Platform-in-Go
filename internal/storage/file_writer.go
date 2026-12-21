package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// FileWriter appends batches to one JSON Lines file per day (UTC),
// for example data/logs-2026-12-17.jsonl. Each line is one event.
type FileWriter struct {
	dir string
	now func() time.Time // replaceable in tests

	mu sync.Mutex // workers share one writer; only one may append at a time
}

// NewFileWriter makes dir if needed and returns a writer that saves there.
func NewFileWriter(dir string) (*FileWriter, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating data directory: %w", err)
	}
	return &FileWriter{dir: dir, now: time.Now}, nil
}

// WriteBatch appends the batch in a single write and syncs it to disk,
// so a batch reported as saved survives a crash.
func (f *FileWriter) WriteBatch(ctx context.Context, batch []logs.LogEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Encode first, outside the lock, so workers only queue up for the write.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf) // Encode adds the newline after each event
	for _, e := range batch {
		if err := enc.Encode(e); err != nil {
			return fmt.Errorf("encoding event %s: %w", e.ID, err)
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	path := filepath.Join(f.dir, "logs-"+f.now().UTC().Format("2006-01-02")+".jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("opening %s: %w", path, err)
	}
	if _, err := file.Write(buf.Bytes()); err != nil {
		_ = file.Close() // the write error is the one to report
		return fmt.Errorf("writing %s: %w", path, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close() // the sync error is the one to report
		return fmt.Errorf("syncing %s: %w", path, err)
	}
	return file.Close()
}
