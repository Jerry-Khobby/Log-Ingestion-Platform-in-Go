package pipeline

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

func TestQueueFullReturns503(t *testing.T) {
	// One slot and no workers, so the second event has nowhere to go.
	q := NewQueue(1, 10*time.Millisecond)
	mux := http.NewServeMux()
	logs.NewHandler(q, logs.DefaultLimits()).Routes(mux)

	send := func() *httptest.ResponseRecorder {
		body := `{
			"service_name": "payment-service",
			"severity": "ERROR",
			"message": "Payment processing failed",
			"event_timestamp": "2026-12-10T10:30:00Z"
		}`
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		mux.ServeHTTP(rec, req)
		return rec
	}

	if rec := send(); rec.Code != http.StatusAccepted {
		t.Fatalf("first event: status = %d, want %d", rec.Code, http.StatusAccepted)
	}

	rec := send()
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("second event: status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if !strings.Contains(rec.Body.String(), `"code":"queue_full"`) {
		t.Errorf("body = %s, want code queue_full", rec.Body)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want %q", got, "1")
	}
}

func TestClosedQueueReturnsShuttingDown(t *testing.T) {
	q := NewQueue(1, 10*time.Millisecond)
	q.Close()
	mux := http.NewServeMux()
	logs.NewHandler(q, logs.DefaultLimits()).Routes(mux)

	body := `{"service_name":"a","severity":"INFO","message":"m","event_timestamp":"2026-12-10T10:30:00Z"}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/logs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"shutting_down"`) {
		t.Errorf("got %d %s, want 503 shutting_down", rec.Code, rec.Body)
	}
}

func TestEnqueueAfterCloseIsSafe(t *testing.T) {
	q := NewQueue(1, 10*time.Millisecond)
	q.Close()
	q.Close() // closing twice must not panic

	if err := q.Enqueue(context.Background(), logs.LogEvent{}); !errors.Is(err, ErrClosed) {
		t.Errorf("Enqueue after Close: err = %v, want ErrClosed", err)
	}
}

// Many goroutines send while the queue is closed. Nothing may panic, and every
// event that was accepted must still be readable afterwards.
func TestCloseDuringEnqueue(t *testing.T) {
	const senders = 100
	q := NewQueue(senders, time.Second)

	var wg sync.WaitGroup
	results := make(chan error, senders)
	for range senders {
		wg.Go(func() {
			results <- q.Enqueue(context.Background(), logs.LogEvent{})
		})
	}
	q.Close()
	wg.Wait()
	close(results)

	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else if !errors.Is(err, ErrClosed) {
			t.Errorf("unexpected error: %v", err)
		}
	}

	drained := 0
	for range q.Events() {
		drained++
	}
	if drained != accepted {
		t.Errorf("drained %d events, want %d", drained, accepted)
	}
}
