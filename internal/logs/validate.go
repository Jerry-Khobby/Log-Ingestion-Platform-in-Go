package logs

import (
	"encoding/json"
	"fmt"
	"strings"
)

// FieldError describes one problem with one field.
type FieldError struct {
	Field string `json:"field"`
	Issue string `json:"issue"`
}

// ValidationError holds every problem found in an event.
type ValidationError struct {
	Problems []FieldError
}

// Error makes ValidationError satisfy Go's built-in error interface.
func (v *ValidationError) Error() string {
	parts := make([]string, 0, len(v.Problems))
	for _, p := range v.Problems {
		parts = append(parts, p.Field+": "+p.Issue)
	}
	return "invalid log event: " + strings.Join(parts, "; ")
}

// Normalize tidies up fields so small formatting differences don't fail validation.
func (e *LogEvent) Normalize() {
	e.ServiceName = strings.ToLower(strings.TrimSpace(e.ServiceName))
	e.Severity = Severity(strings.ToUpper(strings.TrimSpace(string(e.Severity))))
	e.Message = strings.TrimSpace(e.Message)
	if !e.EventTimestamp.IsZero() {
		e.EventTimestamp = e.EventTimestamp.UTC()
	}
}

const nulIssue = `must not contain the NUL character (\u0000)`

// hasNUL reports whether a decoded JSON value contains a NUL character, in any
// string or object key at any depth. Postgres can't store NUL, and a batch is
// saved all or nothing, so one such event would fail every event saved with it.
func hasNUL(v any) bool {
	switch v := v.(type) {
	case string:
		return strings.ContainsRune(v, 0)
	case []any:
		for _, item := range v {
			if hasNUL(item) {
				return true
			}
		}
	case map[string]any:
		for key, item := range v {
			if hasNUL(key) || hasNUL(item) {
				return true
			}
		}
	}
	return false
}

// Limits caps the size of what clients send.
type Limits struct {
	MaxBodyBytes     int64 // the whole request body
	MaxMessageBytes  int
	MaxMetadataBytes int // metadata as JSON
	MaxBulkEvents    int // events in one bulk request
}

// DefaultLimits are the limits used when no settings override them.
func DefaultLimits() Limits {
	return Limits{MaxBodyBytes: 1 << 20, MaxMessageBytes: 8 << 10, MaxMetadataBytes: 16 << 10, MaxBulkEvents: 1000}
}

// Validate checks every field. It returns nil if the event is valid,
// or a *ValidationError listing every problem found.
func (e *LogEvent) Validate(limits Limits) error {
	var problems []FieldError

	add := func(field, issue string) {
		problems = append(problems, FieldError{Field: field, Issue: issue})
	}

	if e.ServiceName == "" {
		add("service_name", "is required")
	} else if len(e.ServiceName) > 100 {
		add("service_name", "must be at most 100 characters")
	} else if hasNUL(e.ServiceName) {
		add("service_name", nulIssue)
	}

	if e.Severity == "" {
		add("severity", "is required")
	} else if !e.Severity.IsValid() {
		add("severity", "must be one of DEBUG, INFO, WARNING, ERROR, FATAL")
	}

	if e.Message == "" {
		add("message", "is required")
	} else if len(e.Message) > limits.MaxMessageBytes {
		add("message", fmt.Sprintf("must be at most %d bytes", limits.MaxMessageBytes))
	} else if hasNUL(e.Message) {
		add("message", nulIssue)
	}

	if hasNUL(e.Metadata) {
		add("metadata", nulIssue)
	} else if e.Metadata != nil {
		if b, err := json.Marshal(e.Metadata); err != nil || len(b) > limits.MaxMetadataBytes {
			add("metadata", fmt.Sprintf("must be at most %d bytes as JSON", limits.MaxMetadataBytes))
		}
	}

	if e.EventTimestamp.IsZero() {
		add("event_timestamp", "is required")
	} else if y := e.EventTimestamp.UTC().Year(); y < 1 || y > 9999 {
		// A time zone offset can push the year out of range. Go can't write
		// such a time as JSON, so it would break reading the event back.
		add("event_timestamp", "must be between the years 1 and 9999 in UTC")
	}

	if len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	return nil
}
