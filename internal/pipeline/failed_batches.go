package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// FailedBatch describes a batch that could not be saved to the database.
type FailedBatch struct {
	FailedAt   time.Time `json:"failed_at"`
	EventCount int       `json:"event_count"`
	Error      string    `json:"error"`
	InFile     bool      `json:"in_file"` // false means the events were lost
}

// FailedBatches remembers the most recent failed batches and serves them over
// HTTP. Only these summaries are limited and lost on restart: the events
// themselves are in the failed-batch files.
type FailedBatches struct {
	mu     sync.Mutex
	recent []FailedBatch // a ring: once full, the oldest entry is overwritten
	next   int           // where the next entry goes once the ring is full
	total  int
}

// NewFailedBatches remembers up to capacity batches.
func NewFailedBatches(capacity int) *FailedBatches {
	return &FailedBatches{recent: make([]FailedBatch, 0, capacity)}
}

func (f *FailedBatches) add(b FailedBatch) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.total++
	if len(f.recent) < cap(f.recent) {
		f.recent = append(f.recent, b)
		return
	}
	f.recent[f.next] = b
	f.next = (f.next + 1) % len(f.recent)
}

// Recent returns the remembered batches, newest first, and how many have
// failed since the server started.
func (f *FailedBatches) Recent() ([]FailedBatch, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.recent)
	out := make([]FailedBatch, n)
	for i := range n {
		out[n-1-i] = f.recent[(f.next+i)%n]
	}
	return out, f.total
}

// ServeHTTP answers GET /api/v1/failed-batches.
func (f *FailedBatches) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	recent, total := f.Recent()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		Data  []FailedBatch `json:"data"`
		Total int           `json:"total"`
	}{recent, total}); err != nil {
		slog.Warn("writing failed batches response failed", "error", err)
	}
}

// publicReason describes err for API clients. Connection errors contain the
// database's address and user name, so those stay in the server log.
func publicReason(err error) string {
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr):
		return fmt.Sprintf("%s (SQLSTATE %s)", pgErr.Message, pgErr.Code)
	case errors.Is(err, context.DeadlineExceeded):
		return "the write timed out"
	case errors.Is(err, context.Canceled):
		return "the write was cancelled by shutdown"
	}
	return "storage is unavailable"
}
