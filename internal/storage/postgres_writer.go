package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// InsertStrategy is how a batch gets into the logs table. The build plan
// names them A to D; docs/benchmarks.md compares them.
type InsertStrategy string

const (
	// StrategyRow (A) inserts one row per statement. The slow baseline that
	// batching is measured against.
	StrategyRow InsertStrategy = "row"

	// StrategyUnnest (B) sends the batch as seven arrays in one INSERT statement.
	StrategyUnnest InsertStrategy = "unnest"

	// StrategyCopyDirect (C) copies the batch straight into logs. The fastest,
	// but NOT safe to retry: one already-stored ID fails the whole batch.
	StrategyCopyDirect InsertStrategy = "copy-direct"

	// StrategyCopy (D) copies the batch into a temporary table with COPY,
	// then inserts from there. Close to raw COPY speed and safe to retry.
	// The default.
	StrategyCopy InsertStrategy = "copy"
)

// Strategies lists every strategy, in the plan's order.
var Strategies = []InsertStrategy{StrategyRow, StrategyUnnest, StrategyCopyDirect, StrategyCopy}

// RetrySafe reports whether writing the same batch twice is harmless: an
// event whose ID is already stored is skipped, not duplicated or rejected.
func (s InsertStrategy) RetrySafe() bool { return s != StrategyCopyDirect }

// columns is the order every strategy writes in.
var columns = []string{"id", "service_name", "severity", "message", "metadata", "event_timestamp", "ingested_at"}

// PostgresWriter saves batches to the logs table.
type PostgresWriter struct {
	pool     *pgxpool.Pool
	strategy InsertStrategy
}

// NewPostgresWriter connects to the database and checks it can be reached.
// maxConns caps the pool; give it at least one connection per worker.
func NewPostgresWriter(ctx context.Context, url string, maxConns int, strategy InsertStrategy) (*PostgresWriter, error) {
	if !slices.Contains(Strategies, strategy) {
		return nil, fmt.Errorf("unknown insert strategy %q", strategy)
	}

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parsing database URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("creating connection pool: %w", err)
	}

	// The pool connects lazily, so ping now to fail at startup, not on the first batch.
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connecting to database: %w", err)
	}

	return &PostgresWriter{pool: pool, strategy: strategy}, nil
}

// Close waits for borrowed connections to be returned, then closes them all.
func (p *PostgresWriter) Close() { p.pool.Close() }

// PoolStats returns the connections in use and the total time spent waiting
// for one.
func (p *PostgresWriter) PoolStats() (int32, time.Duration) {
	s := p.pool.Stat()
	return s.AcquiredConns(), s.AcquireDuration()
}

// Ping checks that the database answers.
func (p *PostgresWriter) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

// WriteBatch saves the whole batch in one transaction: either every new event
// is stored, or none is.
func (p *PostgresWriter) WriteBatch(ctx context.Context, batch []logs.LogEvent) error {
	if len(batch) == 0 {
		return nil
	}
	switch p.strategy {
	case StrategyRow:
		return p.writeRows(ctx, batch)
	case StrategyUnnest:
		return p.writeUnnest(ctx, batch)
	case StrategyCopyDirect:
		return p.writeCopyDirect(ctx, batch)
	default:
		return p.writeCopy(ctx, batch)
	}
}

// writeRows sends one INSERT per event: a round trip to the database each.
func (p *PostgresWriter) writeRows(ctx context.Context, batch []logs.LogEvent) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, e := range batch {
		if _, err := tx.Exec(ctx, `
			INSERT INTO logs (id, service_name, severity, message, metadata, event_timestamp, ingested_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO NOTHING`,
			e.ID, e.ServiceName, string(e.Severity), e.Message,
			metadataOrEmpty(e.Metadata), e.EventTimestamp, e.IngestedAt); err != nil {
			return fmt.Errorf("inserting event %s: %w", e.ID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing batch: %w", err)
	}
	return nil
}

// writeCopyDirect copies the batch straight into logs. COPY is all or
// nothing, so it needs no transaction of its own.
func (p *PostgresWriter) writeCopyDirect(ctx context.Context, batch []logs.LogEvent) error {
	if _, err := p.pool.CopyFrom(ctx, pgx.Identifier{"logs"}, columns, copyRows(batch)); err != nil {
		return fmt.Errorf("copying batch: %w", err)
	}
	return nil
}

// copyRows feeds a batch to COPY in the order of columns.
func copyRows(batch []logs.LogEvent) pgx.CopyFromSource {
	return pgx.CopyFromSlice(len(batch), func(i int) ([]any, error) {
		e := batch[i]
		return []any{e.ID, e.ServiceName, string(e.Severity), e.Message,
			metadataOrEmpty(e.Metadata), e.EventTimestamp, e.IngestedAt}, nil
	})
}

func (p *PostgresWriter) writeCopy(ctx context.Context, batch []logs.LogEvent) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	// Undoes everything on an early return. After Commit it does nothing and
	// returns an error, which is safe to ignore.
	defer func() { _ = tx.Rollback(ctx) }()

	// COPY is the fastest way in, but it fails the whole batch on a single
	// duplicate ID. Copying into a staging table first lets the final INSERT
	// skip duplicates instead.
	if _, err := tx.Exec(ctx,
		`CREATE TEMP TABLE logs_stage (LIKE logs INCLUDING DEFAULTS) ON COMMIT DROP`); err != nil {
		return fmt.Errorf("creating staging table: %w", err)
	}

	_, err = tx.CopyFrom(ctx, pgx.Identifier{"logs_stage"}, columns, copyRows(batch))
	if err != nil {
		return fmt.Errorf("copying batch: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO logs (id, service_name, severity, message, metadata, event_timestamp, ingested_at)
		SELECT id, service_name, severity, message, metadata, event_timestamp, ingested_at
		FROM logs_stage
		ON CONFLICT (id) DO NOTHING`); err != nil {
		return fmt.Errorf("inserting from staging table: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing batch: %w", err)
	}
	return nil
}

func (p *PostgresWriter) writeUnnest(ctx context.Context, batch []logs.LogEvent) error {
	n := len(batch)
	ids := make([]string, n)
	services := make([]string, n)
	severities := make([]string, n)
	messages := make([]string, n)
	metadata := make([]string, n)
	eventTimes := make([]time.Time, n)
	ingestedTimes := make([]time.Time, n)

	for i, e := range batch {
		md, err := json.Marshal(metadataOrEmpty(e.Metadata))
		if err != nil {
			return fmt.Errorf("encoding metadata of event %s: %w", e.ID, err)
		}
		ids[i], services[i], severities[i], messages[i], metadata[i] =
			e.ID, e.ServiceName, string(e.Severity), e.Message, string(md)
		eventTimes[i], ingestedTimes[i] = e.EventTimestamp, e.IngestedAt
	}

	// Seven array parameters, whatever the batch size. Listing rows as
	// VALUES ($1, $2, ...) would hit Postgres's limit of 65,535 parameters
	// at about 9,000 rows.
	_, err := p.pool.Exec(ctx, `
		INSERT INTO logs (id, service_name, severity, message, metadata, event_timestamp, ingested_at)
		SELECT id::uuid, service_name, severity, message, metadata::jsonb, event_timestamp, ingested_at
		FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::timestamptz[], $7::timestamptz[])
			AS t(id, service_name, severity, message, metadata, event_timestamp, ingested_at)
		ON CONFLICT (id) DO NOTHING`,
		ids, services, severities, messages, metadata, eventTimes, ingestedTimes)
	if err != nil {
		return fmt.Errorf("inserting batch: %w", err)
	}
	return nil
}

// RecordDeadLetter keeps an event that the logs table rejected, and why.
func (p *PostgresWriter) RecordDeadLetter(ctx context.Context, e logs.LogEvent, cause error) error {
	event, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encoding dead letter %s: %w", e.ID, err)
	}
	code := "unknown"
	var pgErr *pgconn.PgError
	if errors.As(cause, &pgErr) {
		code = pgErr.Code
	}
	if _, err := p.pool.Exec(ctx,
		`INSERT INTO dead_letters (error_code, error, event) VALUES ($1, $2, $3::text::json)`,
		code, cause.Error(), string(event)); err != nil {
		return fmt.Errorf("inserting dead letter: %w", err)
	}
	return nil
}

// metadataOrEmpty stores missing metadata as {} to match the column's NOT NULL default.
func metadataOrEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}
