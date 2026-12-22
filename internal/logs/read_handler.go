package logs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/middleware"
)

const (
	defaultLimit = 50
	maxLimit     = 200
	maxWindow    = 31 * 24 * time.Hour

	// queryTimeout stops a slow read from holding a database connection
	// that the workers need for saving.
	queryTimeout = 5 * time.Second
)

// ErrNotFound is returned by a LogReader when no event has the given ID.
var ErrNotFound = errors.New("log event not found")

// Filter says which events to list. Zero values mean "no filter".
type Filter struct {
	ServiceName string
	Severity    Severity
	StartTime   time.Time // inclusive
	EndTime     time.Time // exclusive
	Page        int       // starts at 1
	Limit       int
}

// Offset is how many events come before this page.
func (f Filter) Offset() int64 { return int64(f.Page-1) * int64(f.Limit) }

// LogReader finds stored events.
type LogReader interface {
	// GetLog returns ErrNotFound if no event has this ID.
	GetLog(ctx context.Context, id string) (LogEvent, error)
	// ListLogs returns one page, newest first, and the total number of matches.
	ListLogs(ctx context.Context, f Filter) ([]LogEvent, int64, error)
}

// ReadHandler serves the endpoints that read events back.
type ReadHandler struct {
	reader LogReader
}

// NewReadHandler builds a ReadHandler that looks events up through r.
func NewReadHandler(r LogReader) *ReadHandler {
	return &ReadHandler{reader: r}
}

// Routes registers the handler's endpoints on mux.
func (h *ReadHandler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/logs", h.listLogs)
	mux.HandleFunc("GET /api/v1/logs/{id}", h.getLog)
}

type listResponse struct {
	Data       []LogEvent `json:"data"`
	Pagination pagination `json:"pagination"`
}

type pagination struct {
	Page  int   `json:"page"`
	Limit int   `json:"limit"`
	Total int64 `json:"total"`
}

func (h *ReadHandler) listLogs(w http.ResponseWriter, r *http.Request) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_query", "query string is malformed", nil)
		return
	}
	filter, problems := parseFilter(params)
	if len(problems) > 0 {
		writeError(w, r, http.StatusBadRequest, "invalid_query", "request has invalid query parameters", problems)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
	defer cancel()

	events, total, err := h.reader.ListLogs(ctx, filter)
	if err != nil {
		slog.Error("listing logs failed", "request_id", middleware.RequestIDFrom(r.Context()), "error", err)
		writeError(w, r, http.StatusInternalServerError, "internal_error", "could not read log events", nil)
		return
	}
	if events == nil {
		events = []LogEvent{} // so an empty page is [] in JSON, not null
	}
	writeJSON(w, http.StatusOK, listResponse{
		Data:       events,
		Pagination: pagination{Page: filter.Page, Limit: filter.Limit, Total: total},
	})
}

func (h *ReadHandler) getLog(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_id", "id must be a UUID", nil)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
	defer cancel()

	e, err := h.reader.GetLog(ctx, id.String())
	if errors.Is(err, ErrNotFound) {
		writeError(w, r, http.StatusNotFound, "not_found", "no log event has this id", nil)
		return
	}
	if err != nil {
		slog.Error("reading log failed", "request_id", middleware.RequestIDFrom(r.Context()), "event_id", id, "error", err)
		writeError(w, r, http.StatusInternalServerError, "internal_error", "could not read the log event", nil)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

var queryParams = []string{"service_name", "severity", "start_time", "end_time", "page", "limit"}

// parseFilter reads the query parameters and reports every problem it finds.
func parseFilter(params url.Values) (Filter, []FieldError) {
	f := Filter{Page: 1, Limit: defaultLimit}
	var problems []FieldError
	add := func(field, issue string) {
		problems = append(problems, FieldError{Field: field, Issue: issue})
	}

	// Reject misspelled names: ignoring "sevrity=ERROR" would return every event.
	for name := range params {
		if !slices.Contains(queryParams, name) {
			add(name, "is not a known parameter")
		}
	}
	slices.SortFunc(problems, func(a, b FieldError) int { return strings.Compare(a.Field, b.Field) })

	// Service names and severities are tidied the same way as on the way in.
	name := params.Get("service_name")
	f.ServiceName = strings.ToLower(strings.TrimSpace(name))
	if !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		add("service_name", "contains invalid characters") // Postgres can't compare these
	}

	f.Severity = Severity(strings.ToUpper(strings.TrimSpace(params.Get("severity"))))
	if f.Severity != "" && !f.Severity.IsValid() {
		add("severity", "must be one of DEBUG, INFO, WARNING, ERROR, FATAL")
	}

	parseTime := func(name string) time.Time {
		v := params.Get(name)
		if v == "" {
			return time.Time{}
		}
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			add(name, "must be an RFC 3339 time, like 2026-12-10T10:30:00Z")
		}
		return t
	}
	f.StartTime = parseTime("start_time")
	f.EndTime = parseTime("end_time")
	if !f.StartTime.IsZero() && !f.EndTime.IsZero() {
		if !f.StartTime.Before(f.EndTime) {
			add("start_time", "must be before end_time")
		} else if f.EndTime.Sub(f.StartTime) > maxWindow {
			add("end_time", "must be at most 31 days after start_time")
		}
	}

	if v := params.Get("page"); v != "" {
		n, err := strconv.ParseInt(v, 10, 32) // 32 bits, so Offset can't overflow
		if err != nil || n < 1 {
			add("page", "must be a whole number, at least 1")
		}
		f.Page = int(n)
	}
	if v := params.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxLimit {
			add("limit", "must be a whole number from 1 to 200")
		}
		f.Limit = n
	}

	return f, problems
}
