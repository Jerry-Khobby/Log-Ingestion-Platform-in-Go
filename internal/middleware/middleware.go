// Package middleware wraps every HTTP request: it gives the request an ID,
// recovers from panics, and logs one line when the request ends.
package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Header carries the request ID in both directions.
const Header = "X-Request-ID"

type ctxKey struct{}

// RequestIDFrom returns the ID of the request ctx belongs to, or "".
func RequestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// RequestID keeps a caller's X-Request-ID when it looks safe, or makes a new
// one, and sends it back in the response so the two sides can be matched up.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(Header)
		if !validID(id) {
			id = uuid.NewString()
		}
		w.Header().Set(Header, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, id)))
	})
}

// validID accepts up to 128 visible ASCII characters, so a client can't put
// line breaks or huge values into the logs.
func validID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, c := range []byte(id) {
		if c <= ' ' || c > '~' {
			return false
		}
	}
	return true
}

// Recover turns a panic in a handler into a 500 response instead of a dropped
// connection, and logs the stack trace.
func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w}
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			if p == http.ErrAbortHandler { // a deliberate abort, not a bug
				panic(p)
			}
			id := RequestIDFrom(r.Context())
			slog.Error("handler panicked",
				"request_id", id,
				"method", r.Method,
				"path", r.URL.Path,
				"panic", fmt.Sprint(p),
				"stack", string(debug.Stack()))
			if rec.status != 0 {
				return // the response has started, so it can't be replaced
			}
			writeError(w, r, http.StatusInternalServerError, "internal_error", "something went wrong")
		}()
		next.ServeHTTP(rec, r)
	})
}

// quietRoutes are polled constantly by health checks and Prometheus, so they
// are only logged when they fail.
var quietRoutes = map[string]bool{"/health": true, "/ready": true, "/metrics": true}

// requestInfo collects facts that handlers further in learn, such as the
// API key's name, so the access log can include them.
type requestInfo struct {
	client string
}

type infoKey struct{}

// setClient records the name of the API key that made the request.
func setClient(ctx context.Context, name string) {
	if info, ok := ctx.Value(infoKey{}).(*requestInfo); ok {
		info.client = name
	}
}

// AccessLog writes one structured line per request when it ends.
func AccessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{ResponseWriter: w}
		info := &requestInfo{}
		r = r.WithContext(context.WithValue(r.Context(), infoKey{}, info))
		next.ServeHTTP(rec, r)

		status := rec.code()
		route := Route(r)
		if quietRoutes[route] && status < 400 {
			return
		}
		attrs := []any{
			"request_id", RequestIDFrom(r.Context()),
			"method", r.Method,
			"route", route,
			"path", r.URL.Path,
			"status", status,
			"bytes", rec.bytes,
			"duration_ms", float64(time.Since(start).Microseconds()) / 1000,
			"remote", r.RemoteAddr,
		}
		if info.client != "" {
			attrs = append(attrs, "client", info.client)
		}
		slog.Info("request", attrs...)
	})
}

// writeError sends the API's error envelope from middleware.
func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	type detail struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		RequestID string `json:"request_id,omitempty"`
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error detail `json:"error"`
	}{detail{code, message, RequestIDFrom(r.Context())}}) // the client may be gone; nothing to do
}

// Route is the pattern the request matched, such as /api/v1/logs/{id}, or
// "unmatched". Read it after the mux has handled the request.
func Route(r *http.Request) string {
	if _, path, ok := strings.Cut(r.Pattern, " "); ok {
		return path
	}
	if r.Pattern != "" {
		return r.Pattern
	}
	return "unmatched"
}

// recorder remembers the status code and size of a response.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

func (r *recorder) code() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
