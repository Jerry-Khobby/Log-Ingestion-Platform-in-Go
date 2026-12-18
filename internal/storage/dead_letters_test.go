package storage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
)

// One event that Postgres can't store must cost only itself, not its batch.
// Validation normally stops such events, so this skips it.
func TestPostgresBisectIsolatesPoisonRow(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, w *PostgresWriter, conn *pgx.Conn) {
		ctx := context.Background()
		failed, err := NewFileWriter(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		const n = 500
		q := pipeline.NewQueue(n, time.Second)
		var poisonID string
		for i := range n {
			e := testEvent(t, "fine")
			if i == 123 {
				e.Metadata = map[string]any{"k": "a\x00b"}
				poisonID = e.ID
			}
			if err := q.Enqueue(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
		q.Close()
		pipeline.StartWorkers(ctx, 1, q, pipeline.Sinks{Writer: w, DeadLetters: w, Failed: failed}, pipeline.WorkerConfig{
			BatchSize: n, FlushInterval: time.Hour, MaxAttempts: 2,
			RetryBaseDelay: time.Millisecond, RetryMaxDelay: time.Millisecond, WriteTimeout: 10 * time.Second,
		}).Wait()

		if got := count(t, conn); got != n-1 {
			t.Errorf("logs rows = %d, want %d", got, n-1)
		}
		var rows int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM dead_letters").Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != 1 {
			t.Fatalf("dead letters = %d, want 1", rows)
		}
		var code, reason, event string
		if err := conn.QueryRow(ctx, "SELECT error_code, error, event::text FROM dead_letters").Scan(&code, &reason, &event); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(code, "22") || reason == "" {
			t.Errorf("code = %q, error = %q; want a 22xxx code and a reason", code, reason)
		}
		if !strings.Contains(event, poisonID) || !strings.Contains(event, `a\u0000b`) {
			t.Errorf("event = %s, want the original with its NUL", event)
		}
	})
}
