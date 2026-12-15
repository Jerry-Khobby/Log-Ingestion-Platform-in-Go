package logs

import "strings"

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

// Validate checks the required fields. It returns nil if the event is valid,
// or a *ValidationError listing every problem found.
func (e *LogEvent) Validate() error {
	var problems []FieldError

	add := func(field, issue string) {
		problems = append(problems, FieldError{Field: field, Issue: issue})
	}

	if e.ServiceName == "" {
		add("service_name", "is required")
	} else if len(e.ServiceName) > 100 {
		add("service_name", "must be at most 100 characters")
	}

	if e.Severity == "" {
		add("severity", "is required")
	} else if !e.Severity.IsValid() {
		add("severity", "must be one of DEBUG, INFO, WARNING, ERROR, FATAL")
	}

	if e.Message == "" {
		add("message", "is required")
	}

	if e.EventTimestamp.IsZero() {
		add("event_timestamp", "is required")
	}

	if len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	return nil
}