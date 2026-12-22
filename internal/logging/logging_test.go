package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestNewJSON(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, "json", "info")
	if err != nil {
		t.Fatal(err)
	}
	logger.Debug("hidden")
	logger.Info("batch saved", "worker", 2, Ms("duration_ms", 1500*time.Microsecond))

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not one JSON line: %q: %v", buf.String(), err)
	}
	if line["level"] != "INFO" || line["msg"] != "batch saved" || line["worker"] != 2.0 || line["duration_ms"] != 1.5 {
		t.Errorf("line = %v", line)
	}
	if strings.Contains(buf.String(), "hidden") {
		t.Error("a debug line was written at info level")
	}
}

func TestNewText(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, "TEXT", "Debug")
	if err != nil {
		t.Fatal(err)
	}
	logger.Debug("shown", "worker", 1)
	if !strings.Contains(buf.String(), "level=DEBUG msg=shown worker=1") {
		t.Errorf("text output = %q", buf.String())
	}
}

func TestNewRejectsUnknownSettings(t *testing.T) {
	for _, tt := range []struct{ format, level string }{{"xml", "info"}, {"json", "verbose"}, {"", "info"}, {"json", ""}} {
		if _, err := New(&bytes.Buffer{}, tt.format, tt.level); err == nil {
			t.Errorf("New(%q, %q) = nil error, want one", tt.format, tt.level)
		}
	}
}

func TestParseLevel(t *testing.T) {
	want := map[string]slog.Level{"debug": slog.LevelDebug, "INFO": slog.LevelInfo, "warn": slog.LevelWarn, "Warning": slog.LevelWarn, "error": slog.LevelError}
	for in, lvl := range want {
		if got, err := ParseLevel(in); err != nil || got != lvl {
			t.Errorf("ParseLevel(%q) = %v, %v; want %v", in, got, err, lvl)
		}
	}
}
