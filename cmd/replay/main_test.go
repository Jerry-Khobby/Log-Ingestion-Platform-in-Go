package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
)

// fakeDB rejects events with the message "bad", and everything once down is set.
type fakeDB struct {
	stored map[string]logs.LogEvent
	dead   []string
	calls  int
	downAt int // the write call from which the database is down; 0 means never
}

func (f *fakeDB) WriteBatch(_ context.Context, batch []logs.LogEvent) error {
	f.calls++
	if f.downAt > 0 && f.calls >= f.downAt {
		return errors.New("connection refused")
	}
	for _, e := range batch {
		if e.Message == "bad" {
			return &pgconn.PgError{Code: "22P05"}
		}
	}
	for _, e := range batch {
		f.stored[e.ID] = e
	}
	return nil
}

func (f *fakeDB) RecordDeadLetter(_ context.Context, e logs.LogEvent, _ error) error {
	f.dead = append(f.dead, e.ID)
	return nil
}

func line(t *testing.T, msg string) string {
	t.Helper()
	b, err := json.Marshal(logs.LogEvent{ID: uuid.NewString(), ServiceName: "test", Severity: logs.SeverityInfo, Message: msg})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func replayLines(t *testing.T, db *fakeDB, content string) (result, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "logs.jsonl")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	db.stored = map[string]logs.LogEvent{}
	r := newReplayer(db, db, pipeline.WorkerConfig{BatchSize: 2, MaxAttempts: 1, WriteTimeout: time.Minute})
	res, err := r.file(context.Background(), path)

	after, readErr := os.ReadFile(path)
	if readErr != nil || string(after) != content {
		t.Error("replay changed the file")
	}
	return res, err
}

func TestReplaySavesEveryEvent(t *testing.T) {
	db := &fakeDB{}
	long := line(t, strings.Repeat("x", 200_000))                   // longer than bufio.Scanner allows
	content := line(t, "a") + "\r\n\n" + long + "\n" + line(t, "c") // no newline at the end
	res, err := replayLines(t, db, content)
	if err != nil || res != (result{saved: 3}) || len(db.stored) != 3 {
		t.Errorf("result %+v, stored %d, err %v; want 3 saved", res, len(db.stored), err)
	}
}

func TestReplaySkipsUnreadableLines(t *testing.T) {
	db := &fakeDB{}
	content := line(t, "a") + "\n" + `{"id":"cut o` + "\n" + `{"message":"no id"}` + "\n" + line(t, "b") + "\n"
	res, err := replayLines(t, db, content)
	if err != nil || res != (result{saved: 2, unreadable: 2}) {
		t.Errorf("result %+v, err %v; want 2 saved, 2 unreadable", res, err)
	}
}

func TestReplayMovesRejectedEventsToDeadLetters(t *testing.T) {
	db := &fakeDB{}
	res, err := replayLines(t, db, line(t, "a")+"\n"+line(t, "bad")+"\n"+line(t, "c")+"\n")
	if err != nil || res != (result{saved: 2, rejected: 1}) || len(db.dead) != 1 {
		t.Errorf("result %+v, dead %d, err %v; want 2 saved, 1 rejected", res, len(db.dead), err)
	}
}

func TestReplayStopsWhenDatabaseIsDown(t *testing.T) {
	db := &fakeDB{downAt: 2}
	var content string
	for range 10 {
		content += line(t, "a") + "\n"
	}
	res, err := replayLines(t, db, content)
	if !errors.Is(err, errStopped) || res != (result{saved: 2}) || db.calls != 2 {
		t.Errorf("result %+v, calls %d, err %v; want 2 saved, then stopped", res, db.calls, err)
	}
}

func TestExpand(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.jsonl", "b.jsonl", "c.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	files, err := expand([]string{filepath.Join(dir, "*.jsonl")})
	if err != nil || len(files) != 2 {
		t.Errorf("files = %v, err = %v; want 2 files", files, err)
	}
	if _, err := expand([]string{filepath.Join(dir, "missing.jsonl")}); err == nil {
		t.Error("expected an error when nothing matches")
	}
}
