package logs

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/middleware"
)

type acceptAll struct{}

func (acceptAll) Enqueue(context.Context, LogEvent) error { return nil }

const validBody = `{"service_name":"a","severity":"INFO","message":"m","event_timestamp":"2026-12-10T10:30:00Z"}`

func post(contentType, body string, limits Limits) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	NewHandler(acceptAll{}, limits).Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	middleware.RequestID(mux).ServeHTTP(rec, req)
	return rec
}

func TestCreateLogStatusCodes(t *testing.T) {
	small := DefaultLimits()
	small.MaxBodyBytes = 50

	tests := []struct {
		name, contentType, body string
		limits                  Limits
		status                  int
		code                    string
	}{
		{"accepted", "application/json", validBody, DefaultLimits(), 202, ""},
		{"charset is fine", "application/json; charset=utf-8", validBody, DefaultLimits(), 202, ""},
		{"no content type", "", validBody, DefaultLimits(), 415, "unsupported_media_type"},
		{"form data", "application/x-www-form-urlencoded", validBody, DefaultLimits(), 415, "unsupported_media_type"},
		{"text", "text/plain", validBody, DefaultLimits(), 415, "unsupported_media_type"},
		{"body too large", "application/json", validBody, small, 413, "payload_too_large"},
		{"not json", "application/json", "{oops", DefaultLimits(), 400, "invalid_json"},
		{"unknown field", "application/json", `{"servce_name":"a"}`, DefaultLimits(), 400, "invalid_json"},
		{"invalid event", "application/json", `{"service_name":"a"}`, DefaultLimits(), 422, "validation_failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := post(tt.contentType, tt.body, tt.limits)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body)
			}
			if tt.code == "" {
				return
			}
			var body errorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != tt.code {
				t.Errorf("code = %q, want %q", body.Error.Code, tt.code)
			}
			if id := rec.Header().Get(middleware.Header); id == "" || body.Error.RequestID != id {
				t.Errorf("request_id = %q, want the X-Request-ID header %q", body.Error.RequestID, id)
			}
		})
	}
}
