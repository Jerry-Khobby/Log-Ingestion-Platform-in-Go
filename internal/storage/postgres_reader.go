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

// ListLogs returns one page of matching events, newest first. Paging by
// number also counts every match; paging by cursor skips that.
func (r *PostgresReader) ListLogs(ctx context.Context, f logs.Filter) (logs.ListResult, error) {
	var res logs.ListResult
	where, args := whereClause(f)

	if f.After == nil {
		if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM logs`+where, args...).Scan(&res.Total); err != nil {
			return logs.ListResult{}, fmt.Errorf("counting events: %w", err)
		}
	}

	// id breaks ties between equal timestamps, so no event moves between pages.
	// "logs." means the uuid column, not the id::text in the SELECT list, so an
	// index on (event_timestamp, id) can return rows already sorted.
	// One extra row shows whether another page follows.
	query := fmt.Sprintf(`%s%s ORDER BY logs.event_timestamp DESC, logs.id DESC LIMIT $%d`, selectLogs, where, len(args)+1)
	args = append(args, f.Limit+1)
	if f.After == nil {
		query += fmt.Sprintf(` OFFSET $%d`, len(args)+1)
		args = append(args, f.Offset())
	}
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return logs.ListResult{}, fmt.Errorf("querying events: %w", err)
	}
	events, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return logs.ListResult{}, fmt.Errorf("reading events: %w", err)
	}
	if len(events) > f.Limit {
		events, res.HasMore = events[:f.Limit], true
	}
	res.Events = events
	return res, nil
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
	if f.After != nil {
		// A row comparison, so an index on (event_timestamp, id) can seek
		// straight to the cursor instead of skipping rows like OFFSET does.
		args = append(args, f.After.Timestamp, f.After.ID)
		conditions = append(conditions, fmt.Sprintf("(event_timestamp, id) < ($%d, $%d::uuid)", len(args)-1, len(args)))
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
