package logs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/metrics"
)

// bulkRequest is the body of POST /api/v1/logs/bulk. Each event is kept raw
// so one malformed event is reported on its own instead of failing the request.
type bulkRequest struct {
	Events []json.RawMessage `json:"events"`
}

type bulkResponse struct {
	Status   string       `json:"status"` // accepted, partial or rejected
	Accepted int          `json:"accepted"`
	Rejected int          `json:"rejected"`
	Results  []bulkResult `json:"results"`
}

type bulkResult struct {
	Index   int        `json:"index"`
	Status  string     `json:"status"` // accepted or rejected
	EventID string     `json:"event_id,omitempty"`
	Error   *bulkError `json:"error,omitempty"`
}

type bulkError struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Details []FieldError `json:"details,omitempty"`
}

func (h *Handler) createLogs(w http.ResponseWriter, r *http.Request) {
	// 1. Checks on the whole request. These fail it outright, before any
	// event is looked at, so they are not counted as events.
	if !isJSON(r.Header.Get("Content-Type")) {
		writeError(w, r, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json", nil)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.limits.MaxBodyBytes)

	var req bulkRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", fmt.Sprintf("request body must be at most %d bytes", h.limits.MaxBodyBytes), nil)
			return
		}
		writeError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
		return
	}
	if len(req.Events) == 0 {
		writeError(w, r, http.StatusBadRequest, "invalid_request", `"events" must be an array with at least one event`, nil)
		return
	}
	if len(req.Events) > h.limits.MaxBulkEvents {
		writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", fmt.Sprintf("a bulk request can hold at most %d events", h.limits.MaxBulkEvents), nil)
		return
	}
	metrics.LogsReceived.WithLabelValues("bulk").Add(float64(len(req.Events)))

	// 2. Check every event before queueing any of them.
	results := make([]bulkResult, len(req.Events))
	events := make([]LogEvent, len(req.Events))
	for i, raw := range req.Events {
		results[i].Index = i
		if berr := h.decodeEvent(raw, &events[i]); berr != nil {
			results[i].Status, results[i].Error = "rejected", berr
			continue
		}
		results[i].Status = "valid" // becomes accepted or rejected below
	}

	// 3. Queue the valid events in order. Once the queue refuses one, refuse
	// the rest the same way, so the client resends a single tail of events.
	var stopped *bulkError
	for i := range results {
		if results[i].Status != "valid" {
			continue
		}
		if stopped == nil {
			if err := h.queue.Enqueue(r.Context(), events[i]); err != nil {
				code, message := enqueueFailure(err)
				stopped = &bulkError{Code: code, Message: message}
			}
		}
		if stopped != nil {
			metrics.LogsRejected.WithLabelValues(stopped.Code).Inc()
			results[i].Status, results[i].Error = "rejected", stopped
			continue
		}
		metrics.LogsAccepted.Inc()
		results[i].Status, results[i].EventID = "accepted", events[i].ID
	}

	// 4. Summarise.
	resp := bulkResponse{Results: results}
	for _, res := range results {
		if res.Status == "accepted" {
			resp.Accepted++
		} else {
			resp.Rejected++
		}
	}
	status := http.StatusAccepted
	switch {
	case resp.Rejected == 0:
		resp.Status = "accepted"
	case resp.Accepted > 0:
		resp.Status = "partial"
	default:
		resp.Status = "rejected"
		status = http.StatusUnprocessableEntity // every event is invalid
		if stopped != nil {
			status = http.StatusServiceUnavailable // some could succeed later
		}
	}
	if stopped != nil {
		w.Header().Set("Retry-After", "1") // seconds
	}
	writeJSON(w, status, resp)
}

// decodeEvent decodes, tidies and checks one event from a bulk request, and
// fills in the fields the server owns. It returns nil if the event is valid.
func (h *Handler) decodeEvent(raw json.RawMessage, e *LogEvent) *bulkError {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(e); err != nil {
		metrics.LogsRejected.WithLabelValues("invalid_json").Inc()
		return &bulkError{Code: "invalid_json", Message: "event is not a valid log event: " + err.Error()}
	}
	if err := h.prepare(e); err != nil {
		var verr *ValidationError
		if errors.As(err, &verr) {
			metrics.LogsRejected.WithLabelValues("validation_failed").Inc()
			return &bulkError{Code: "validation_failed", Message: "event has invalid fields", Details: verr.Problems}
		}
		return &bulkError{Code: "internal_error", Message: "something went wrong"}
	}
	return nil
}
