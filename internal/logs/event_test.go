package logs

import (
	"encoding/json"
	"testing"
)

func TestDecodeLogEvent(t *testing.T) {
	body := []byte(`{
		"service_name": "payment-service",
		"severity": "ERROR",
		"message": "Payment processing failed",
		"event_timestamp": "2026-12-10T10:30:00Z",
		"metadata": {"transaction_id": "TXN001", "amount": 250}
	}`)

	var e LogEvent
	if err := json.Unmarshal(body, &e); err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if e.ServiceName != "payment-service" {
		t.Errorf("ServiceName = %q, want %q", e.ServiceName, "payment-service")
	}
	if !e.Severity.IsValid() {
		t.Errorf("severity %q should be valid", e.Severity)
	}
	if e.EventTimestamp.Year() != 2026 {
		t.Errorf("EventTimestamp = %v, want year 2026", e.EventTimestamp)
	}

	t.Logf("decoded: %+v", e)
}


func TestSeverityIsValid(t *testing.T) {
	tests := []struct {
		input Severity
		want  bool
	}{
		{"INFO", true},
		{"FATAL", true},
		{"CRITICAL", false},
		{"info", false}, // lowercase isn't valid; Normalize fixes this later
		{"", false},
	}

	for _, tt := range tests {
		got := tt.input.IsValid()
		if got != tt.want {
			t.Errorf("Severity(%q).IsValid() = %v, want %v", tt.input, got, tt.want)
		}
	}
}