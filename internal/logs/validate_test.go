package logs

import (
	"errors"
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := validEvent()
			tt.modify(&e)

			err := e.Validate()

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