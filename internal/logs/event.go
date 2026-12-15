package logs 

import "time"

// Severity is how serious a log event is.
type Severity string

// The five allowed severity levels.
const (
	SeverityDebug   Severity = "DEBUG"
	SeverityInfo    Severity = "INFO"
	SeverityWarning Severity = "WARNING"
	SeverityError   Severity = "ERROR"
	SeverityFatal   Severity = "FATAL"
)


// IsValid reports whether s is one of the five allowed levels.
func (s Severity) IsValid() bool {
	switch s {
	case SeverityDebug, SeverityInfo, SeverityWarning, SeverityError, SeverityFatal:
		return true
	}
	return false
}


// LogEvent is one structured log message sent by an application.
type LogEvent struct {
	ID             string         `json:"id"`
	ServiceName    string         `json:"service_name"`
	Severity       Severity       `json:"severity"`
	Message        string         `json:"message"`
	Metadata       map[string]any `json:"metadata,omitempty"`
	EventTimestamp time.Time      `json:"event_timestamp"`
	IngestedAt     time.Time      `json:"ingested_at"`
}