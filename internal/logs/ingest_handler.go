package logs

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/metrics"
)

const maxBodyBytes = 1 << 20 // 1 MiB

// ErrShuttingDown is returned by an Enqueuer that has stopped accepting events.
var ErrShuttingDown = errors.New("shutting down")

// Enqueuer is anything that can accept an event for later processing.
// In week 2 the real queue will satisfy this; for now main.go passes a stand-in.
type Enqueuer interface {
	Enqueue(ctx context.Context, e LogEvent) error
}

// Handler serves the log endpoints.
type Handler struct {
	queue Enqueuer
}

// NewHandler builds a Handler that sends accepted events to q.
func NewHandler(q Enqueuer) *Handler {
	return &Handler{queue: q}
}

// Routes registers the handler's endpoints on mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/logs", h.createLog)
}

func (h *Handler) createLog(w http.ResponseWriter, r *http.Request) {
	metrics.LogsReceived.WithLabelValues("single").Inc()

	// 1. Refuse bodies bigger than 1 MiB.
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	// 2. Decode the JSON body into a LogEvent.
	var e LogEvent
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			metrics.LogsRejected.WithLabelValues("too_large").Inc()
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body must be at most 1 MiB", nil)
			return
		}
		metrics.LogsRejected.WithLabelValues("invalid_json").Inc()
		writeError(w, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
		return
	}

	// 3. Tidy up, then check the rules.
	e.Normalize()
	if err := e.Validate(); err != nil {
		var verr *ValidationError
		if errors.As(err, &verr) {
			metrics.LogsRejected.WithLabelValues("validation_failed").Inc()
			writeError(w, http.StatusUnprocessableEntity, "validation_failed", "request has invalid fields", verr.Problems)
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", "something went wrong", nil)
		return
	}

	// 4. Fill in the fields the server owns.
	id, err := uuid.NewV7()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "could not generate an ID", nil)
		return
	}
	e.ID = id.String()
	e.IngestedAt = time.Now().UTC()

	// 5. Hand the event over for processing.
	if err := h.queue.Enqueue(r.Context(), e); err != nil {
		w.Header().Set("Retry-After", "1") // seconds
		if errors.Is(err, ErrShuttingDown) {
			metrics.LogsRejected.WithLabelValues("shutting_down").Inc()
			writeError(w, http.StatusServiceUnavailable, "shutting_down", "the server is shutting down, try again shortly", nil)
			return
		}
		metrics.LogsRejected.WithLabelValues("queue_full").Inc()
		writeError(w, http.StatusServiceUnavailable, "queue_full", "the server is busy, try again shortly", nil)
		return
	}

	metrics.LogsAccepted.Inc()

	// 6. Tell the client it was accepted.
	writeJSON(w, http.StatusAccepted, acceptedResponse{
		Status:  "accepted",
		Message: "Log event accepted for processing",
		EventID: e.ID,
	})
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
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Details []FieldError `json:"details,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("writing response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string, details []FieldError) {
	writeJSON(w, status, errorResponse{
		Error: errorDetail{Code: code, Message: message, Details: details},
	})
}
