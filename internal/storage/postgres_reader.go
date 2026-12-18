package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

const selectLogs = `SELECT id::text, service_name, severity, message, metadata, event_timestamp, ingested_at FROM logs`

// PostgresReader reads events back from the logs table.
type PostgresReader struct {
	pool *pgxpool.Pool
}

// Reader returns a reader that shares the writer's connection pool.
func (p *PostgresWriter) Reader() *PostgresReader { return &PostgresReader{pool: p.pool} }

// GetLog returns the event with this ID, or logs.ErrNotFound.
func (r *PostgresReader) GetLog(ctx context.Context, id string) (logs.LogEvent, error) {
	rows, err := r.pool.Query(ctx, selectLogs+` WHERE id = $1`, id)
	if err != nil {
		return logs.LogEvent{}, fmt.Errorf("querying event: %w", err)
	}
	e, err := pgx.CollectExactlyOneRow(rows, scanEvent)
	if errors.Is(err, pgx.ErrNoRows) {
		return logs.LogEvent{}, logs.ErrNotFound
	}
	if err != nil {
		return logs.LogEvent{}, fmt.Errorf("reading event: %w", err)
	}
	return e, nil
}

// ListLogs returns one page of matching events, newest first, and how many
// events match in total.
func (r *PostgresReader) ListLogs(ctx context.Context, f logs.Filter) ([]logs.LogEvent, int64, error) {
	where, args := whereClause(f)

	var total int64
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM logs`+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("counting events: %w", err)
	}

	// id breaks ties between equal timestamps, so no event moves between pages.
	query := fmt.Sprintf(`%s%s ORDER BY event_timestamp DESC, id DESC LIMIT $%d OFFSET $%d`,
		selectLogs, where, len(args)+1, len(args)+2)
	rows, err := r.pool.Query(ctx, query, append(args, f.Limit, f.Offset())...)
	if err != nil {
		return nil, 0, fmt.Errorf("querying events: %w", err)
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return nil, 0, fmt.Errorf("reading events: %w", err)
	}
	return events, total, nil
}

// whereClause includes only the filters that are set, so Postgres can pick the
// best index. Values always travel as parameters, never inside the SQL text.
func whereClause(f logs.Filter) (string, []any) {
	var conditions []string
	var args []any
	add := func(condition string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf("%s $%d", condition, len(args)))
	}

	if f.ServiceName != "" {
		add("service_name =", f.ServiceName)
	}
	if f.Severity != "" {
		add("severity =", string(f.Severity))
	}
	if !f.StartTime.IsZero() {
		add("event_timestamp >=", f.StartTime)
	}
	if !f.EndTime.IsZero() {
		add("event_timestamp <", f.EndTime)
	}

	if len(conditions) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func scanEvent(row pgx.CollectableRow) (logs.LogEvent, error) {
	var e logs.LogEvent
	err := row.Scan(&e.ID, &e.ServiceName, &e.Severity, &e.Message, &e.Metadata, &e.EventTimestamp, &e.IngestedAt)
	// pgx returns times in the machine's local zone; the API always uses UTC.
	e.EventTimestamp = e.EventTimestamp.UTC()
	e.IngestedAt = e.IngestedAt.UTC()
	return e, err
}
