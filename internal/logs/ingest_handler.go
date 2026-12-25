package logs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/metrics"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/middleware"
)

// ErrShuttingDown is returned by an Enqueuer that has stopped accepting events.
var ErrShuttingDown = errors.New("shutting down")

// Enqueuer is anything that can accept an event for later processing.
// In week 2 the real queue will satisfy this; for now main.go passes a stand-in.
type Enqueuer interface {
	Enqueue(ctx context.Context, e LogEvent) error
}

// Handler serves the log endpoints.
type Handler struct {
	queue  Enqueuer
	limits Limits
}

// NewHandler builds a Handler that sends accepted events to q.
func NewHandler(q Enqueuer, limits Limits) *Handler {
	return &Handler{queue: q, limits: limits}
}

// Routes registers the handler's endpoints on mux, which may add auth.
func (h *Handler) Routes(mux middleware.Router) {
	mux.HandleFunc("POST /api/v1/logs", h.createLog)
	mux.HandleFunc("POST /api/v1/logs/bulk", h.createLogs)
}

func (h *Handler) createLog(w http.ResponseWriter, r *http.Request) {
	metrics.LogsReceived.WithLabelValues("single").Inc()

	// 1. Only JSON is accepted, and only up to the size limit.
	if !isJSON(r.Header.Get("Content-Type")) {
		metrics.LogsRejected.WithLabelValues("unsupported_media_type").Inc()
		writeError(w, r, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json", nil)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.limits.MaxBodyBytes)

	// 2. Decode the JSON body into a LogEvent.
	var e LogEvent
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			metrics.LogsRejected.WithLabelValues("too_large").Inc()
			writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", fmt.Sprintf("request body must be at most %d bytes", h.limits.MaxBodyBytes), nil)
			return
		}
		metrics.LogsRejected.WithLabelValues("invalid_json").Inc()
		writeError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
		return
	}

	// 3. Tidy up, check the rules and fill in the fields the server owns.
	if err := h.prepare(&e); err != nil {
		var verr *ValidationError
		if errors.As(err, &verr) {
			metrics.LogsRejected.WithLabelValues("validation_failed").Inc()
			writeError(w, r, http.StatusUnprocessableEntity, "validation_failed", "request has invalid fields", verr.Problems)
			return
		}
		writeError(w, r, http.StatusInternalServerError, "internal_error", "something went wrong", nil)
		return
	}

	// 4. Hand the event over for processing.
	if err := h.queue.Enqueue(r.Context(), e); err != nil {
		code, message := enqueueFailure(err)
		metrics.LogsRejected.WithLabelValues(code).Inc()
		w.Header().Set("Retry-After", "1") // seconds
		writeError(w, r, http.StatusServiceUnavailable, code, message, nil)
		return
	}

	metrics.LogsAccepted.Inc()

	// 5. Tell the client it was accepted.
	writeJSON(w, http.StatusAccepted, acceptedResponse{
		Status:  "accepted",
		Message: "Log event accepted for processing",
		EventID: e.ID,
	})
}

// prepare tidies and checks an event, then gives it an ID and ingest time.
// It returns a *ValidationError if the event breaks a rule.
func (h *Handler) prepare(e *LogEvent) error {
	e.Normalize()
	if err := e.Validate(h.limits); err != nil {
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generating an ID: %w", err)
	}
	e.ID = id.String()
	e.IngestedAt = time.Now().UTC()
	return nil
}

// enqueueFailure turns a queue error into an error code and message.
func enqueueFailure(err error) (code, message string) {
	if errors.Is(err, ErrShuttingDown) {
		return "shutting_down", "the server is shutting down, try again shortly"
	}
	return "queue_full", "the server is busy, try again shortly"
}

// ---------- response helpers ----------

type acceptedResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	EventID string `json:"event_id"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code      string       `json:"code"`
	Message   string       `json:"message"`
	RequestID string       `json:"request_id,omitempty"`
	Details   []FieldError `json:"details,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("writing response failed", "error", err)
	}
}

// writeError sends the error envelope, with the request's ID so a client can
// quote it when reporting a problem.
func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string, details []FieldError) {
	writeJSON(w, status, errorResponse{Error: errorDetail{
		Code:      code,
		Message:   message,
		RequestID: middleware.RequestIDFrom(r.Context()),
		Details:   details,
	}})
}

// isJSON accepts application/json with or without parameters such as charset.
func isJSON(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && mediaType == "application/json"
}
