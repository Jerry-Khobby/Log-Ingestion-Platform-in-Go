package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logging"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/metrics"
)

// BatchWriter saves a batch of events somewhere durable: Postgres or a file.
// Writing the same batch twice must be harmless, because batches are retried.
type BatchWriter interface {
	WriteBatch(ctx context.Context, batch []logs.LogEvent) error
}

// DeadLetterStore keeps single events that the database will never accept,
// along with the reason.
type DeadLetterStore interface {
	RecordDeadLetter(ctx context.Context, e logs.LogEvent, cause error) error
}

// Sinks are the places an event can end up. Every event reaches exactly one.
type Sinks struct {
	Writer      BatchWriter
	DeadLetters DeadLetterStore // may be nil; its events then go to Failed
	Failed      BatchWriter     // used when Writer is unreachable, so it mustn't depend on the database
	History     *FailedBatches  // summaries of what went to Failed; may be nil
}

// WorkerConfig says when a worker saves its batch and how hard it tries.
type WorkerConfig struct {
	BatchSize     int           // save as soon as the batch holds this many events
	FlushInterval time.Duration // save whatever is there at least this often

	MaxAttempts    int // tries per write, including the first
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	WriteTimeout   time.Duration // limit for one attempt
}

// StartWorkers launches n workers that read from the queue and save batches
// through sinks. The returned WaitGroup finishes once every worker has
// stopped, which happens after the queue is closed and empty.
// Cancelling ctx aborts writes and retries; what is left goes to sinks.Failed.
func StartWorkers(ctx context.Context, n int, q *Queue, sinks Sinks, cfg WorkerConfig) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 1; i <= n; i++ {
		w := NewWorker(i, sinks, cfg)
		wg.Go(func() { w.Run(ctx, q.Events()) })
	}
	return &wg
}

// Worker collects events into a batch and saves it when the batch is full,
// when the flush interval passes, or when the queue closes.
type Worker struct {
	id    int
	sinks Sinks
	cfg   WorkerConfig
}

// NewWorker builds a worker. id only identifies it in the logs.
func NewWorker(id int, sinks Sinks, cfg WorkerConfig) *Worker {
	return &Worker{id: id, sinks: sinks, cfg: cfg}
}

// Run processes events until in is closed and empty.
//
// There is deliberately no ctx.Done() case: stopping on a signal would drop
// every event still queued. ctx only bounds the writes.
func (w *Worker) Run(ctx context.Context, in <-chan logs.LogEvent) {
	batch := make([]logs.LogEvent, 0, w.cfg.BatchSize)
	ticker := time.NewTicker(w.cfg.FlushInterval)
	defer ticker.Stop()

	flush := func(reason string) {
		if len(batch) == 0 {
			return
		}
		w.persist(ctx, batch, reason)
		// A fresh slice, not batch[:0]: the writer may still hold the old one,
		// and reusing its backing array would overwrite those events.
		batch = make([]logs.LogEvent, 0, w.cfg.BatchSize)
	}

	for {
		select {
		case e, ok := <-in:
			if !ok { // queue closed and fully drained
				flush("shutdown")
				return
			}
			batch = append(batch, e)
			if len(batch) >= w.cfg.BatchSize {
				flush("size")
				// Restart the timer so it doesn't fire on a nearly empty batch.
				ticker.Reset(w.cfg.FlushInterval)
			}
		case <-ticker.C:
			flush("timer")
		}
	}
}

// persist saves one batch. It never returns an error: an event that can't be
// saved is recorded as a dead letter or in the failed store instead.
func (w *Worker) persist(ctx context.Context, batch []logs.LogEvent, reason string) {
	start := time.Now()
	saved := w.Save(ctx, batch)
	metrics.BatchFlushes.WithLabelValues(reason).Inc()
	metrics.BatchSize.Observe(float64(len(batch)))
	metrics.BatchFlushDuration.Observe(time.Since(start).Seconds())
	slog.Debug("batch saved",
		"worker", w.id,
		"saved", saved,
		"events", len(batch),
		"reason", reason,
		logging.Ms("duration_ms", time.Since(start)))
}

// Save stores events and returns how many reached the database. If the database
// rejects one of them, it splits the batch in half until the bad ones are alone.
// A failed write stores nothing, so splitting never half-writes a batch.
func (w *Worker) Save(ctx context.Context, events []logs.LogEvent) int {
	err := w.retry(ctx, func(ctx context.Context) error {
		return w.sinks.Writer.WriteBatch(ctx, events)
	})
	if err == nil {
		now := time.Now()
		metrics.LogsPersisted.Add(float64(len(events)))
		for _, e := range events {
			metrics.IngestToPersist.Observe(now.Sub(e.IngestedAt).Seconds())
		}
		return len(events)
	}
	if classify(err) != permanentData {
		w.recordFailed(events, err)
		return 0
	}
	if len(events) == 1 {
		w.recordDeadLetter(ctx, events[0], err)
		return 0
	}
	mid := len(events) / 2
	return w.Save(ctx, events[:mid]) + w.Save(ctx, events[mid:])
}

// retry calls write until it works, fails permanently, or runs out of attempts.
func (w *Worker) retry(ctx context.Context, write func(context.Context) error) error {
	for attempt := 0; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, w.cfg.WriteTimeout)
		err := write(attemptCtx)
		cancel()
		if err != nil {
			metrics.StorageErrors.WithLabelValues(classify(err).String()).Inc()
		}
		if err == nil || classify(err) != transient || attempt+1 >= w.cfg.MaxAttempts || ctx.Err() != nil {
			return err
		}

		metrics.StorageRetries.Inc()
		delay := backoff(attempt, w.cfg.RetryBaseDelay, w.cfg.RetryMaxDelay, rand.Int64N)
		slog.Warn("storage write failed, retrying",
			"worker", w.id,
			"attempt", attempt+1,
			"max_attempts", w.cfg.MaxAttempts,
			logging.Ms("retry_in_ms", delay),
			"error", err)
		select {
		case <-time.After(delay):
		case <-ctx.Done(): // shutting down: don't wait out the delay
			return err
		}
	}
}

// recordDeadLetter keeps one event the database rejected.
func (w *Worker) recordDeadLetter(ctx context.Context, e logs.LogEvent, cause error) {
	err := errors.New("no dead letter store")
	if w.sinks.DeadLetters != nil {
		err = w.retry(ctx, func(ctx context.Context) error {
			return w.sinks.DeadLetters.RecordDeadLetter(ctx, e, cause)
		})
	}
	if err != nil {
		slog.Error("could not record dead letter", "worker", w.id, "event_id", e.ID, "error", err)
		w.recordFailed([]logs.LogEvent{e}, cause)
		return
	}
	metrics.DeadLetterRows.Inc()
	slog.Warn("event rejected by the database, recorded as a dead letter", "worker", w.id, "event_id", e.ID, "error", cause)
}

// recordFailed is the last resort. It ignores the worker's context on purpose:
// after a shutdown timeout that is cancelled, and these events still need saving.
func (w *Worker) recordFailed(events []logs.LogEvent, cause error) {
	err := w.sinks.Failed.WriteBatch(context.Background(), events)
	metrics.FailedBatches.Inc()
	metrics.FailedEvents.Add(float64(len(events)))
	if err != nil {
		metrics.LostEvents.Add(float64(len(events)))
	}
	if w.sinks.History != nil {
		w.sinks.History.add(FailedBatch{
			FailedAt:   time.Now().UTC(),
			EventCount: len(events),
			Error:      publicReason(cause),
			InFile:     err == nil,
		})
	}
	if err != nil {
		slog.Error("events lost: could not write the failed-batch file", "worker", w.id, "events", len(events), "error", err, "cause", cause)
		return
	}
	slog.Error("batch failed, events kept in the failed-batch file", "worker", w.id, "events", len(events), "error", cause)
}
