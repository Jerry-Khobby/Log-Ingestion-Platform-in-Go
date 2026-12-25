package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

const (
	keyA = "key-for-client-a-0123456789"
	keyB = "key-for-client-b-0123456789"
)

// authMux has one protected route and one open route, registered the way the
// server does it.
func authMux(rps float64, burst int) *http.ServeMux {
	mux := http.NewServeMux()
	auth := NewAuth(map[string]string{"client-a": keyA, "client-b": keyB}, rps, burst)
	Protect(mux, auth.Wrap).HandleFunc("GET /api/v1/logs/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	return mux
}

func request(path, key string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if key != "" {
		req.Header.Set(APIKeyHeader, key)
	}
	return req
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Error struct {
			Code      string `json:"code"`
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("not an error envelope: %q", rec.Body)
	}
	if body.Error.RequestID == "" {
		t.Error("error has no request_id")
	}
	return body.Error.Code
}

func TestAuthRejectsMissingAndWrongKeys(t *testing.T) {
	for name, key := range map[string]string{
		"missing":        "",
		"wrong":          "not-a-real-key-0123456789",
		"prefix of real": keyA[:20],
		"real plus more": keyA + "x",
	} {
		t.Run(name, func(t *testing.T) {
			rec, logs := serve(authMux(100, 100), request("/api/v1/logs/abc", key))
			if rec.Code != http.StatusUnauthorized || errorCode(t, rec) != "unauthorized" {
				t.Fatalf("got %d %s, want 401 unauthorized", rec.Code, rec.Body)
			}
			if rec.Body.String() == "ok" {
				t.Error("the handler ran")
			}
			// The route is still known, so metrics and logs group rejections correctly.
			if !strings.Contains(logs, "route=/api/v1/logs/{id}") || !strings.Contains(logs, "status=401") {
				t.Errorf("access log = %q", logs)
			}
		})
	}
}

func TestAuthAcceptsEachKey(t *testing.T) {
	for name, key := range map[string]string{"client-a": keyA, "client-b": keyB} {
		rec, logs := serve(authMux(100, 100), request("/api/v1/logs/abc", key))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("%s: got %d %s", name, rec.Code, rec.Body)
		}
		if !strings.Contains(logs, "client="+name) {
			t.Errorf("%s: access log has no client name: %q", name, logs)
		}
		if strings.Contains(logs, key) {
			t.Errorf("%s: access log contains the key", name)
		}
	}
}

func TestAuthLeavesOpenRoutesAlone(t *testing.T) {
	rec, _ := serve(authMux(100, 100), request("/health", ""))
	if rec.Code != http.StatusOK {
		t.Errorf("/health without a key: status %d, want 200", rec.Code)
	}
}

func TestRateLimitPerKey(t *testing.T) {
	mux := authMux(0.5, 3) // 3 at once, then one every 2 seconds
	for i := range 3 {
		if rec, _ := serve(mux, request("/api/v1/logs/abc", keyA)); rec.Code != http.StatusOK {
			t.Fatalf("request %d within the burst: status %d", i+1, rec.Code)
		}
	}

	rec, logs := serve(mux, request("/api/v1/logs/abc", keyA))
	if rec.Code != http.StatusTooManyRequests || errorCode(t, rec) != "rate_limited" {
		t.Fatalf("got %d %s, want 429 rate_limited", rec.Code, rec.Body)
	}
	if secs, err := strconv.Atoi(rec.Header().Get("Retry-After")); err != nil || secs < 1 || secs > 2 {
		t.Errorf("Retry-After = %q, want 1 or 2 seconds", rec.Header().Get("Retry-After"))
	}
	if !strings.Contains(logs, "status=429") || !strings.Contains(logs, "client=client-a") {
		t.Errorf("access log = %q", logs)
	}

	// Another key has its own budget.
	if rec, _ := serve(mux, request("/api/v1/logs/abc", keyB)); rec.Code != http.StatusOK {
		t.Errorf("client-b was limited by client-a's requests: status %d", rec.Code)
	}
	// Wrong keys don't use up anyone's budget.
	if rec, _ := serve(mux, request("/api/v1/logs/abc", "wrong-key-0123456789")); rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong key: status %d, want 401", rec.Code)
	}
}
