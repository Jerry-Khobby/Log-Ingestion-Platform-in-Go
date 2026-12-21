package logs

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// validEvent returns an event that passes validation.
// Each test case changes one thing to break it.
func validEvent() LogEvent {
	return LogEvent{
		ServiceName:    "payment-service",
		Severity:       SeverityError,
		Message:        "Payment processing failed",
		EventTimestamp: time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC),
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name      string
		modify    func(e *LogEvent)
		wantField string // "" means the event should be valid
	}{
		{"valid event", func(e *LogEvent) {}, ""},
		{"missing service name", func(e *LogEvent) { e.ServiceName = "" }, "service_name"},
		{"unknown severity", func(e *LogEvent) { e.Severity = "CRITICAL" }, "severity"},
		{"missing message", func(e *LogEvent) { e.Message = "" }, "message"},
		{"missing timestamp", func(e *LogEvent) { e.EventTimestamp = time.Time{} }, "event_timestamp"},
		{"year 10000 in UTC", func(e *LogEvent) {
			e.EventTimestamp = time.Date(9999, 12, 31, 23, 0, 0, 0, time.FixedZone("", -10*60*60))
		}, "event_timestamp"},
		{"NUL in service name", func(e *LogEvent) { e.ServiceName = "a\x00b" }, "service_name"},
		{"NUL in message", func(e *LogEvent) { e.Message = "a\x00b" }, "message"},
		{"NUL in metadata value", func(e *LogEvent) { e.Metadata = map[string]any{"k": "a\x00b"} }, "metadata"},
		{"NUL in metadata key", func(e *LogEvent) { e.Metadata = map[string]any{"a\x00b": 1.0} }, "metadata"},
		{"NUL deep in metadata", func(e *LogEvent) {
			e.Metadata = map[string]any{"list": []any{1.0, map[string]any{"k": "\x00"}}}
		}, "metadata"},
		{"message at the limit", func(e *LogEvent) { e.Message = strings.Repeat("x", 8<<10) }, ""},
		{"message too long", func(e *LogEvent) { e.Message = strings.Repeat("x", 8<<10+1) }, "message"},
		{"message too long in bytes", func(e *LogEvent) { e.Message = strings.Repeat("é", 4<<10+1) }, "message"},
		{"metadata too big", func(e *LogEvent) {
			e.Metadata = map[string]any{"k": strings.Repeat("x", 16<<10)}
		}, "metadata"},
		{"ordinary nested metadata", func(e *LogEvent) {
			e.Metadata = map[string]any{"list": []any{"x", nil, true, map[string]any{"k": 1.0}}}
		}, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := validEvent()
			tt.modify(&e)

			err := e.Validate(DefaultLimits())

			if tt.wantField == "" {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}

			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("expected a *ValidationError, got: %v", err)
			}
			if verr.Problems[0].Field != tt.wantField {
				t.Errorf("problem field = %q, want %q", verr.Problems[0].Field, tt.wantField)
			}
		})
	}
}

func TestNormalize(t *testing.T) {
	e := LogEvent{ServiceName: "  Payment-Service ", Severity: "error", Message: " hi "}
	e.Normalize()

	if e.ServiceName != "payment-service" {
		t.Errorf("ServiceName = %q, want %q", e.ServiceName, "payment-service")
	}
	if e.Severity != SeverityError {
		t.Errorf("Severity = %q, want %q", e.Severity, SeverityError)
	}
	if e.Message != "hi" {
		t.Errorf("Message = %q, want %q", e.Message, "hi")
	}
}
