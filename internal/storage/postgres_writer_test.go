package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// These tests need a real Postgres. They are skipped unless TEST_DATABASE_URL
// is set, for example to the Docker Compose database:
//
//	TEST_DATABASE_URL=postgres://logs:logs@localhost:5432/logs?sslmode=disable go test ./internal/storage
//
// Each test works in its own schema, which it deletes afterwards, so the
// real tables are never touched.
func newTestWriter(t testing.TB, strategy InsertStrategy) (*PostgresWriter, *pgx.Conn) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connecting: %v", err)
	}
	schema := fmt.Sprintf("test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Logf("dropping test schema %s: %v", schema, err)
		}
		_ = admin.Close(context.Background())
	})

	// Point every connection at the test schema, then build the tables there
	// from the real migration files.
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	url += sep + "search_path=" + schema

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	files, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("finding migrations: %v (found %d)", err, len(files))
	}
	sort.Strings(files)
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("running %s: %v", f, err)
		}
	}

	w, err := NewPostgresWriter(ctx, url, 4, strategy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w, conn
}

func testEvent(t *testing.T, msg string) logs.LogEvent {
	t.Helper()
	id, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	return logs.LogEvent{
		ID:             id.String(),
		ServiceName:    "payment-service",
		Severity:       logs.SeverityError,
		Message:        msg,
		Metadata:       map[string]any{"amount": 250.0, "nested": map[string]any{"ok": true}},
		EventTimestamp: time.Date(2026, 12, 10, 10, 30, 0, 123456000, time.UTC),
		IngestedAt:     time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC),
	}
}

func count(t testing.TB, conn *pgx.Conn) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(context.Background(), "SELECT count(*) FROM logs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// forEachStrategy runs a test against every insert strategy.
func forEachStrategy(t *testing.T, test func(t *testing.T, w *PostgresWriter, conn *pgx.Conn)) {
	runStrategies(t, Strategies, test)
}

// forEachRetrySafeStrategy skips copy-direct, which rejects a repeated batch.
func forEachRetrySafeStrategy(t *testing.T, test func(t *testing.T, w *PostgresWriter, conn *pgx.Conn)) {
	var safe []InsertStrategy
	for _, s := range Strategies {
		if s.RetrySafe() {
			safe = append(safe, s)
		}
	}
	runStrategies(t, safe, test)
}

func runStrategies(t *testing.T, strategies []InsertStrategy, test func(t *testing.T, w *PostgresWriter, conn *pgx.Conn)) {
	for _, s := range strategies {
		t.Run(string(s), func(t *testing.T) {
			w, conn := newTestWriter(t, s)
			test(t, w, conn)
		})
	}
}

func TestPostgresWriteBatchStoresEveryField(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, w *PostgresWriter, conn *pgx.Conn) {
		ctx := context.Background()
		want := testEvent(t, "Payment processing failed")
		noMeta := testEvent(t, "no metadata")
		noMeta.Metadata = nil

		if err := w.WriteBatch(ctx, []logs.LogEvent{want, noMeta}); err != nil {
			t.Fatal(err)
		}

		var got logs.LogEvent
		var sev string
		err := conn.QueryRow(ctx, `
			SELECT id::text, service_name, severity, message, metadata, event_timestamp, ingested_at
			FROM logs WHERE id = $1`, want.ID).
			Scan(&got.ID, &got.ServiceName, &sev, &got.Message, &got.Metadata, &got.EventTimestamp, &got.IngestedAt)
		if err != nil {
			t.Fatal(err)
		}
		got.Severity = logs.Severity(sev)

		if got.ID != want.ID || got.ServiceName != want.ServiceName || got.Severity != want.Severity || got.Message != want.Message {
			t.Errorf("got %+v, want %+v", got, want)
		}
		if !got.EventTimestamp.Equal(want.EventTimestamp) || !got.IngestedAt.Equal(want.IngestedAt) {
			t.Errorf("timestamps = %v, %v; want %v, %v", got.EventTimestamp, got.IngestedAt, want.EventTimestamp, want.IngestedAt)
		}
		if fmt.Sprint(got.Metadata) != fmt.Sprint(want.Metadata) {
			t.Errorf("metadata = %v, want %v", got.Metadata, want.Metadata)
		}

		var meta string
		if err := conn.QueryRow(ctx, "SELECT metadata::text FROM logs WHERE id = $1", noMeta.ID).Scan(&meta); err != nil {
			t.Fatal(err)
		}
		if meta != "{}" {
			t.Errorf("missing metadata stored as %s, want {}", meta)
		}
	})
}

// Saving a batch again, for example after a retry, adds no rows.
func TestPostgresRewriteIsIdempotent(t *testing.T) {
	forEachRetrySafeStrategy(t, func(t *testing.T, w *PostgresWriter, conn *pgx.Conn) {
		ctx := context.Background()
		batch := []logs.LogEvent{testEvent(t, "a"), testEvent(t, "b"), testEvent(t, "c")}

		for range 2 {
			if err := w.WriteBatch(ctx, batch); err != nil {
				t.Fatal(err)
			}
		}
		if n := count(t, conn); n != 3 {
			t.Fatalf("rows = %d, want 3", n)
		}

		// A batch that overlaps an earlier one stores only the new events.
		overlap := []logs.LogEvent{batch[0], testEvent(t, "d")}
		if err := w.WriteBatch(ctx, overlap); err != nil {
			t.Fatal(err)
		}
		if n := count(t, conn); n != 4 {
			t.Fatalf("rows = %d, want 4", n)
		}
	})
}

// One bad event fails the batch, and the transaction leaves nothing half-written.
func TestPostgresBadEventWritesNothing(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, w *PostgresWriter, conn *pgx.Conn) {
		bad := testEvent(t, "bad")
		bad.Severity = "CRITICAL" // the CHECK constraint rejects this

		err := w.WriteBatch(context.Background(), []logs.LogEvent{testEvent(t, "good"), bad})
		if err == nil {
			t.Fatal("expected an error")
		}
		if n := count(t, conn); n != 0 {
			t.Fatalf("rows = %d, want 0", n)
		}
	})
}

// copy-direct is fast because it skips the duplicate check, so a repeated
// batch fails whole. This is why it isn't the default.
func TestPostgresCopyDirectRejectsRewrite(t *testing.T) {
	w, conn := newTestWriter(t, StrategyCopyDirect)
	ctx := context.Background()
	batch := []logs.LogEvent{testEvent(t, "a"), testEvent(t, "b")}
	if err := w.WriteBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}

	err := w.WriteBatch(ctx, []logs.LogEvent{testEvent(t, "new"), batch[0]})
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("err = %v, want unique_violation (23505)", err)
	}
	if n := count(t, conn); n != 2 {
		t.Fatalf("rows = %d, want 2: the new event must not be saved either", n)
	}
}

func TestPostgresLargeBatch(t *testing.T) {
	forEachStrategy(t, func(t *testing.T, w *PostgresWriter, conn *pgx.Conn) {
		batch := make([]logs.LogEvent, 10000) // past the VALUES parameter limit
		for i := range batch {
			batch[i] = testEvent(t, fmt.Sprintf("event %d", i))
		}
		if err := w.WriteBatch(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
		if n := count(t, conn); n != len(batch) {
			t.Fatalf("rows = %d, want %d", n, len(batch))
		}
	})
}

func TestNewPostgresWriterRejectsUnknownStrategy(t *testing.T) {
	_, err := NewPostgresWriter(context.Background(), "postgres://localhost/x", 1, "fast")
	if err == nil {
		t.Fatal("expected an error for an unknown strategy")
	}
}
