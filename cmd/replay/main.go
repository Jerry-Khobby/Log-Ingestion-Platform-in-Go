// Command replay saves the events in failed-batch files to Postgres.
//
//	go run ./cmd/replay                            # every file in DATA_DIR/failed
//	go run ./cmd/replay data/failed/logs-2026-12-18.jsonl
//
// Running it twice on the same file is safe: events that are already stored
// are skipped. It never changes the files.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/google/uuid"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/config"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/storage"
)

func main() {
	flag.Parse()
	log.SetFlags(0)
	if err := run(flag.Args()); err != nil {
		log.Fatalf("replay: %v", err)
	}
}

func run(patterns []string) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	if len(patterns) == 0 {
		patterns = []string{filepath.Join(cfg.DataDir, "failed", "*.jsonl")}
	}
	files, err := expand(patterns)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := storage.NewPostgresWriter(ctx, cfg.DatabaseURL, 1, storage.InsertStrategy(cfg.InsertStrategy))
	if err != nil {
		return err
	}
	defer db.Close()

	r := newReplayer(db, db, pipeline.WorkerConfig{
		BatchSize:      cfg.BatchSize,
		MaxAttempts:    cfg.MaxAttempts,
		RetryBaseDelay: cfg.RetryBaseDelay,
		RetryMaxDelay:  cfg.RetryMaxDelay,
		WriteTimeout:   cfg.DBWriteTimeout,
	})
	unreadable := 0
	for _, path := range files {
		res, err := r.file(ctx, path)
		log.Printf("%s: %d events in the database, %d moved to dead_letters, %d unreadable lines",
			path, res.saved, res.rejected, res.unreadable)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		unreadable += res.unreadable
	}
	if unreadable > 0 {
		return fmt.Errorf("%d lines could not be read and were skipped", unreadable)
	}
	log.Println("done: every event in these files is stored")
	return nil
}

// expand resolves wildcards itself, because Windows shells pass them unchanged.
func expand(patterns []string) ([]string, error) {
	var files []string
	for _, p := range patterns {
		matches, err := filepath.Glob(p)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		if len(matches) == 0 {
			return nil, fmt.Errorf("no files match %s", p)
		}
		files = append(files, matches...)
	}
	return files, nil
}

// errStopped means some events could not be saved, so replay gave up early.
var errStopped = errors.New("stopped because the database could not save a batch; the file is unchanged, so run replay again later")

type result struct {
	saved      int // in the database, whether new or already there
	rejected   int // recorded in dead_letters
	unreadable int // lines that aren't a log event
}

type replayer struct {
	worker    *pipeline.Worker
	unsaved   *counter
	batchSize int
}

func newReplayer(w pipeline.BatchWriter, dead pipeline.DeadLetterStore, cfg pipeline.WorkerConfig) *replayer {
	// Events that still can't be saved are already in the file, so only count them.
	unsaved := &counter{}
	return &replayer{
		worker:    pipeline.NewWorker(1, pipeline.Sinks{Writer: w, DeadLetters: dead, Failed: unsaved}, cfg),
		unsaved:   unsaved,
		batchSize: cfg.BatchSize,
	}
}

// counter is a BatchWriter that only counts the events it is given.
type counter struct{ n int }

func (c *counter) WriteBatch(_ context.Context, batch []logs.LogEvent) error {
	c.n += len(batch)
	return nil
}

// file replays one file, a batch at a time.
func (r *replayer) file(ctx context.Context, path string) (result, error) {
	var res result
	f, err := os.Open(path)
	if err != nil {
		return res, err
	}
	defer func() { _ = f.Close() }() // only read, so a failed close loses nothing

	var batch []logs.LogEvent
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		before := r.unsaved.n
		saved := r.worker.Save(ctx, batch)
		unsaved := r.unsaved.n - before
		res.saved += saved
		res.rejected += len(batch) - saved - unsaved
		batch = nil
		if unsaved > 0 {
			return errStopped
		}
		return nil
	}

	in := bufio.NewReader(f) // not a Scanner, which refuses very long lines
	for n := 1; ; n++ {
		line, readErr := in.ReadBytes('\n')
		if readErr != nil && readErr != io.EOF {
			return res, readErr
		}
		if line = bytes.TrimSpace(line); len(line) > 0 {
			e, err := parse(line)
			if err != nil {
				log.Printf("%s:%d: skipped: %v", path, n, err)
				res.unreadable++
			} else if batch = append(batch, e); len(batch) >= r.batchSize {
				if err := flush(); err != nil {
					return res, err
				}
			}
		}
		if readErr == io.EOF {
			return res, flush()
		}
	}
}

// parse decodes one line. It doesn't run the API's validation: these events
// were accepted once already, and Postgres still rejects any it can't store.
func parse(line []byte) (logs.LogEvent, error) {
	var e logs.LogEvent
	if err := json.Unmarshal(line, &e); err != nil {
		return e, err
	}
	// Without its original ID an event couldn't be replayed safely twice.
	if err := uuid.Validate(e.ID); err != nil {
		return e, fmt.Errorf("invalid id %q", e.ID)
	}
	return e, nil
}
