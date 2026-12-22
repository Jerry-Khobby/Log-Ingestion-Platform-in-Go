package logs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/middleware"
)

// limitedQueue accepts the first n events, then fails every later one with err.
type limitedQueue struct {
	n      int
	err    error
	queued []LogEvent
}

func (q *limitedQueue) Enqueue(_ context.Context, e LogEvent) error {
	if len(q.queued) >= q.n {
		return q.err
	}
	q.queued = append(q.queued, e)
	return nil
}

func postBulk(t *testing.T, q Enqueuer, limits Limits, contentType, body string) (*httptest.ResponseRecorder, bulkResponse) {
	t.Helper()
	mux := http.NewServeMux()
	NewHandler(q, limits).Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/logs/bulk", strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	middleware.RequestID(mux).ServeHTTP(rec, req)

	var resp bulkResponse
	if rec.Code == http.StatusAccepted || rec.Code == http.StatusUnprocessableEntity || rec.Code == http.StatusServiceUnavailable {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decoding response %q: %v", rec.Body.String(), err)
		}
	}
	return rec, resp
}

func bulkBody(events ...string) string {
	return `{"events":[` + strings.Join(events, ",") + `]}`
}

func event(service string) string {
	return fmt.Sprintf(`{"service_name":%q,"severity":"INFO","message":"m","event_timestamp":"2026-12-10T10:30:00Z"}`, service)
}

const missingMessage = `{"service_name":"a","severity":"INFO","event_timestamp":"2026-12-10T10:30:00Z"}`

func TestBulkPartialAcceptance(t *testing.T) {
	q := &limitedQueue{n: 100}
	body := bulkBody(event("a"), missingMessage, `{"servce_name":"typo"}`, event("d"))
	rec, resp := postBulk(t, q, DefaultLimits(), "application/json", body)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body %s", rec.Code, rec.Body)
	}
	if resp.Status != "partial" || resp.Accepted != 2 || resp.Rejected != 2 {
		t.Fatalf("summary = %s %d/%d, want partial 2/2", resp.Status, resp.Accepted, resp.Rejected)
	}
	want := []struct{ status, code string }{
		{"accepted", ""}, {"rejected", "validation_failed"}, {"rejected", "invalid_json"}, {"accepted", ""},
	}
	for i, w := range want {
		got := resp.Results[i]
		if got.Index != i || got.Status != w.status {
			t.Errorf("result %d = index %d %s, want %s", i, got.Index, got.Status, w.status)
		}
		if w.code == "" && (got.EventID == "" || got.Error != nil) {
			t.Errorf("result %d: want an event_id and no error, got %+v", i, got)
		}
		if w.code != "" && (got.Error == nil || got.Error.Code != w.code || got.EventID != "") {
			t.Errorf("result %d: want error %s and no event_id, got %+v", i, w.code, got)
		}
	}
	if d := resp.Results[1].Error.Details; len(d) != 1 || d[0].Field != "message" {
		t.Errorf("details = %+v, want one problem with message", d)
	}

	// Only valid events reach the queue, in order, with the IDs reported.
	if len(q.queued) != 2 || q.queued[0].ServiceName != "a" || q.queued[1].ServiceName != "d" {
		t.Fatalf("queued %+v, want events a and d", q.queued)
	}
	if q.queued[0].ID != resp.Results[0].EventID || q.queued[1].ID != resp.Results[3].EventID {
		t.Error("queued IDs do not match the reported event_ids")
	}
	if rec.Header().Get("Retry-After") != "" {
		t.Error("Retry-After set although the queue accepted every valid event")
	}
}

func TestBulkAllAccepted(t *testing.T) {
	rec, resp := postBulk(t, &limitedQueue{n: 100}, DefaultLimits(), "application/json", bulkBody(event("a"), event("b")))
	if rec.Code != http.StatusAccepted || resp.Status != "accepted" || resp.Accepted != 2 || resp.Rejected != 0 {
		t.Fatalf("got %d %s %d/%d, want 202 accepted 2/0", rec.Code, resp.Status, resp.Accepted, resp.Rejected)
	}
}

func TestBulkQueueFillsPartway(t *testing.T) {
	q := &limitedQueue{n: 2, err: errors.New("queue full")}
	body := bulkBody(event("a"), event("b"), missingMessage, event("c"), event("d"))
	rec, resp := postBulk(t, q, DefaultLimits(), "application/json", body)

	if rec.Code != http.StatusAccepted || resp.Status != "partial" || resp.Accepted != 2 || resp.Rejected != 3 {
		t.Fatalf("got %d %s %d/%d, want 202 partial 2/3", rec.Code, resp.Status, resp.Accepted, resp.Rejected)
	}
	wantCodes := []string{"", "", "validation_failed", "queue_full", "queue_full"}
	for i, code := range wantCodes {
		got := ""
		if resp.Results[i].Error != nil {
			got = resp.Results[i].Error.Code
		}
		if got != code {
			t.Errorf("result %d code = %q, want %q", i, got, code)
		}
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Error("want Retry-After: 1 when the queue refused events")
	}
}

func TestBulkNothingAccepted(t *testing.T) {
	tests := []struct {
		name   string
		q      *limitedQueue
		body   string
		status int
		code   string
	}{
		{"every event invalid", &limitedQueue{n: 100}, bulkBody(missingMessage, `{}`), http.StatusUnprocessableEntity, "validation_failed"},
		{"queue full", &limitedQueue{err: errors.New("full")}, bulkBody(event("a"), event("b")), http.StatusServiceUnavailable, "queue_full"},
		{"shutting down", &limitedQueue{err: fmt.Errorf("closed: %w", ErrShuttingDown)}, bulkBody(event("a")), http.StatusServiceUnavailable, "shutting_down"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, resp := postBulk(t, tt.q, DefaultLimits(), "application/json", tt.body)
			if rec.Code != tt.status || resp.Status != "rejected" || resp.Accepted != 0 {
				t.Fatalf("got %d %s accepted=%d, want %d rejected 0", rec.Code, resp.Status, resp.Accepted, tt.status)
			}
			if got := resp.Results[len(resp.Results)-1].Error.Code; got != tt.code {
				t.Errorf("last result code = %q, want %q", got, tt.code)
			}
		})
	}
}

func TestBulkWholeRequestErrors(t *testing.T) {
	small := DefaultLimits()
	small.MaxBulkEvents = 2
	tiny := DefaultLimits()
	tiny.MaxBodyBytes = 50

	tests := []struct {
		name, contentType, body string
		limits                  Limits
		status                  int
		code                    string
	}{
		{"wrong content type", "text/plain", bulkBody(event("a")), DefaultLimits(), http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"not JSON", "application/json", `{"events":[`, DefaultLimits(), http.StatusBadRequest, "invalid_json"},
		{"array instead of object", "application/json", `[` + event("a") + `]`, DefaultLimits(), http.StatusBadRequest, "invalid_json"},
		{"unknown top-level field", "application/json", `{"events":[],"extra":1}`, DefaultLimits(), http.StatusBadRequest, "invalid_json"},
		{"no events field", "application/json", `{}`, DefaultLimits(), http.StatusBadRequest, "invalid_request"},
		{"empty events", "application/json", `{"events":[]}`, DefaultLimits(), http.StatusBadRequest, "invalid_request"},
		{"too many events", "application/json", bulkBody(event("a"), event("b"), event("c")), small, http.StatusRequestEntityTooLarge, "payload_too_large"},
		{"body too large", "application/json", bulkBody(event("a")), tiny, http.StatusRequestEntityTooLarge, "payload_too_large"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &limitedQueue{n: 100}
			rec, _ := postBulk(t, q, tt.limits, tt.contentType, tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.status, rec.Body)
			}
			var got errorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("decoding error body: %v", err)
			}
			if got.Error.Code != tt.code || got.Error.RequestID == "" {
				t.Errorf("error = %+v, want code %s with a request_id", got.Error, tt.code)
			}
			if len(q.queued) != 0 {
				t.Errorf("%d events queued, want none", len(q.queued))
			}
		})
	}
}
