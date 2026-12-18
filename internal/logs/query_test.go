package logs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const knownID = "01a27ff4-551d-782d-bfe0-491e3c0935d7"

// fakeReader returns fixed results and remembers the last filter.
type fakeReader struct {
	events []LogEvent
	err    error
	filter Filter
	called bool
}

func (f *fakeReader) GetLog(ctx context.Context, id string) (LogEvent, error) {
	f.called = true
	if f.err != nil {
		return LogEvent{}, f.err
	}
	if id != knownID {
		return LogEvent{}, ErrNotFound
	}
	return LogEvent{ID: id}, nil
}

func (f *fakeReader) ListLogs(ctx context.Context, filter Filter) ([]LogEvent, int64, error) {
	f.called = true
	f.filter = filter
	return f.events, int64(len(f.events)), f.err
}

func get(r LogReader, target string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	NewReadHandler(r).Routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func TestGetLog(t *testing.T) {
	tests := []struct {
		name     string
		id       string
		err      error
		status   int
		wantBody string
	}{
		{"found", knownID, nil, 200, `"id":"` + knownID + `"`},
		{"uppercase id", strings.ToUpper(knownID), nil, 200, `"id":"` + knownID + `"`},
		{"not a uuid", "abc", nil, 400, `"code":"invalid_id"`},
		{"unknown", "01a27ff4-551d-782d-bfe0-000000000000", nil, 404, `"code":"not_found"`},
		{"database down", knownID, errors.New("secret detail"), 500, `"code":"internal_error"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := get(&fakeReader{err: tt.err}, "/api/v1/logs/"+tt.id)
			if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Errorf("got %d %s, want %d with %s", rec.Code, rec.Body, tt.status, tt.wantBody)
			}
			if strings.Contains(rec.Body.String(), "secret") {
				t.Error("response leaks the internal error")
			}
		})
	}
}

func TestListLogsParsesFilter(t *testing.T) {
	r := &fakeReader{events: []LogEvent{{ID: knownID}}}
	rec := get(r, "/api/v1/logs?service_name=Payment-Service&severity=error"+
		"&start_time=2026-12-01T00:00:00Z&end_time=2026-12-02T00:00:00Z&page=3&limit=20")
	if rec.Code != 200 {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}

	want := Filter{
		ServiceName: "payment-service",
		Severity:    SeverityError,
		StartTime:   time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		EndTime:     time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC),
		Page:        3,
		Limit:       20,
	}
	if r.filter != want {
		t.Errorf("filter = %+v, want %+v", r.filter, want)
	}
	if got := r.filter.Offset(); got != 40 {
		t.Errorf("offset = %d, want 40", got)
	}

	var body listResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Data) != 1 || body.Pagination != (pagination{Page: 3, Limit: 20, Total: 1}) {
		t.Errorf("body = %+v", body)
	}
}

func TestListLogsDefaults(t *testing.T) {
	r := &fakeReader{}
	rec := get(r, "/api/v1/logs")
	if r.filter != (Filter{Page: 1, Limit: 50}) {
		t.Errorf("filter = %+v, want page 1, limit 50", r.filter)
	}
	if !strings.Contains(rec.Body.String(), `"data":[]`) {
		t.Errorf("body = %s, want an empty data array", rec.Body)
	}
}

func TestListLogsRejectsBadQuery(t *testing.T) {
	tests := []struct {
		query string
		field string
	}{
		{"severity=CRITICAL", "severity"},
		{"start_time=yesterday", "start_time"},
		{"end_time=2026-12-10", "end_time"},
		{"start_time=2026-12-02T00:00:00Z&end_time=2026-12-01T00:00:00Z", "start_time"},
		{"start_time=2026-12-01T00:00:00Z&end_time=2026-12-01T00:00:00Z", "start_time"},
		{"start_time=2026-01-01T00:00:00Z&end_time=2026-12-01T00:00:00Z", "end_time"},
		{"page=0", "page"},
		{"page=abc", "page"},
		{"page=9223372036854775807", "page"},
		{"limit=0", "limit"},
		{"limit=201", "limit"},
		{"sevrity=ERROR", "sevrity"},
		{"service_name=%00", "service_name"},
		{"service_name=%FF", "service_name"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			r := &fakeReader{}
			rec := get(r, "/api/v1/logs?"+tt.query)

			var body errorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if rec.Code != 400 || body.Error.Code != "invalid_query" {
				t.Fatalf("got %d %s, want 400 invalid_query", rec.Code, rec.Body)
			}
			if len(body.Error.Details) != 1 || body.Error.Details[0].Field != tt.field {
				t.Errorf("details = %+v, want one problem with %s", body.Error.Details, tt.field)
			}
			if r.called {
				t.Error("the reader was called for an invalid query")
			}
		})
	}

	if rec := get(&fakeReader{}, "/api/v1/logs?service_name=%zz"); rec.Code != 400 {
		t.Errorf("malformed query: status = %d, want 400", rec.Code)
	}
}

func TestListLogsReaderError(t *testing.T) {
	rec := get(&fakeReader{err: errors.New("secret detail")}, "/api/v1/logs")
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "secret") {
		t.Errorf("got %d %s, want a 500 without the internal error", rec.Code, rec.Body)
	}
}
