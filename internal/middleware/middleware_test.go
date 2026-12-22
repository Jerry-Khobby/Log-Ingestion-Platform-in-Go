package middleware

import (
	"bytes"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// serve runs a request through the same chain the server uses.
func serve(mux http.Handler, req *http.Request) (*httptest.ResponseRecorder, string) {
	var logs bytes.Buffer
	prevLog, prevSlog := log.Writer(), slog.Default()
	log.SetOutput(&logs)
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer func() { log.SetOutput(prevLog); slog.SetDefault(prevSlog) }()

	rec := httptest.NewRecorder()
	RequestID(AccessLog(Recover(mux))).ServeHTTP(rec, req)
	return rec, logs.String()
}

func testMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/logs/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(RequestIDFrom(r.Context())))
	})
	mux.HandleFunc("GET /boom", func(http.ResponseWriter, *http.Request) { panic("bug") })
	mux.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	return mux
}

func TestRequestIDIsGeneratedAndReturned(t *testing.T) {
	rec, logs := serve(testMux(), httptest.NewRequest(http.MethodGet, "/api/v1/logs/abc", nil))
	id := rec.Header().Get(Header)
	if len(id) != 36 || rec.Body.String() != id {
		t.Fatalf("header %q, handler saw %q; want the same new UUID", id, rec.Body)
	}
	for _, want := range []string{"request_id=" + id, "route=/api/v1/logs/{id}", "path=/api/v1/logs/abc", "status=200"} {
		if !strings.Contains(logs, want) {
			t.Errorf("access log %q has no %s", logs, want)
		}
	}
}

func TestRequestIDFromCaller(t *testing.T) {
	tests := map[string]bool{
		"abc-123":                true,
		"has space":              false,
		"line\nbreak":            false,
		strings.Repeat("x", 128): true,
		strings.Repeat("x", 129): false,
	}
	for given, kept := range tests {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/logs/abc", nil)
		req.Header.Set(Header, given)
		rec, _ := serve(testMux(), req)
		if got := rec.Header().Get(Header) == given; got != kept {
			t.Errorf("X-Request-ID %q kept = %v, want %v", given, got, kept)
		}
	}
}

func TestRecoverReturns500(t *testing.T) {
	rec, logs := serve(testMux(), httptest.NewRequest(http.MethodGet, "/boom", nil))
	id := rec.Header().Get(Header)
	want := `{"error":{"code":"internal_error","message":"something went wrong","request_id":"` + id + `"}}`
	if rec.Code != 500 || strings.TrimSpace(rec.Body.String()) != want {
		t.Errorf("got %d %s, want 500 %s", rec.Code, rec.Body, want)
	}
	if !strings.Contains(logs, `msg="handler panicked"`) || !strings.Contains(logs, "panic=bug") || !strings.Contains(logs, "goroutine") || !strings.Contains(logs, "status=500") {
		t.Errorf("logs should have the panic, its stack and a 500 access line:\n%s", logs)
	}
}

func TestQuietRoutesLogOnlyFailures(t *testing.T) {
	_, logs := serve(testMux(), httptest.NewRequest(http.MethodGet, "/health", nil))
	if logs != "" {
		t.Errorf("a healthy /health was logged: %s", logs)
	}
	_, logs = serve(testMux(), httptest.NewRequest(http.MethodGet, "/nowhere", nil))
	if !strings.Contains(logs, "route=unmatched") || !strings.Contains(logs, "status=404") {
		t.Errorf("unmatched request log = %s", logs)
	}
}
