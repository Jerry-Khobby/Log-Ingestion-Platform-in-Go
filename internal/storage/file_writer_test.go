package storage

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

func readLines(t *testing.T, path string) []logs.LogEvent {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()

	var events []logs.LogEvent
	sc := bufio.NewScanner(file)
	for sc.Scan() {
		var e logs.LogEvent
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("line %q is not a valid event: %v", sc.Text(), err)
		}
		events = append(events, e)
	}
	return events
}

func TestFileWriterAppendsOneFilePerDay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data") // doesn't exist yet
	w, err := NewFileWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 12, 17, 23, 0, 0, 0, time.UTC)
	w.now = func() time.Time { return day }

	ctx := context.Background()
	first := []logs.LogEvent{{ID: "a", Metadata: map[string]any{"amount": 250.0}}, {ID: "b"}}
	if err := w.WriteBatch(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBatch(ctx, []logs.LogEvent{{ID: "c"}}); err != nil {
		t.Fatal(err)
	}

	day = day.Add(2 * time.Hour) // past midnight UTC
	if err := w.WriteBatch(ctx, []logs.LogEvent{{ID: "d"}}); err != nil {
		t.Fatal(err)
	}

	got := readLines(t, filepath.Join(dir, "logs-2026-12-17.jsonl"))
	if len(got) != 3 || got[0].ID != "a" || got[1].ID != "b" || got[2].ID != "c" {
		t.Fatalf("first day = %+v, want events a, b, c", got)
	}
	if got[0].Metadata["amount"] != 250.0 {
		t.Errorf("metadata = %v, want amount 250", got[0].Metadata)
	}
	if got := readLines(t, filepath.Join(dir, "logs-2026-12-18.jsonl")); len(got) != 1 || got[0].ID != "d" {
		t.Fatalf("second day = %+v, want event d", got)
	}
}

func TestFileWriterRespectsCancelledContext(t *testing.T) {
	dir := t.TempDir()
	w, err := NewFileWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := w.WriteBatch(ctx, []logs.LogEvent{{ID: "a"}}); err == nil {
		t.Fatal("expected an error for a cancelled context")
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("wrote %d files, want none", len(entries))
	}
}
