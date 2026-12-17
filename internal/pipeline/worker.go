package pipeline

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// BatchWriter saves a batch of events somewhere durable: a file today,
// Postgres in week 5. Workers only know about this interface.
type BatchWriter interface {
	WriteBatch(ctx context.Context, batch []logs.LogEvent) error
}

// WorkerConfig says when a worker saves its batch.
type WorkerConfig struct {
	BatchSize     int           // save as soon as the batch holds this many events
	FlushInterval time.Duration // save whatever is there at least this often
}

// StartWorkers launches n workers that read from the queue and save batches
// through writer. The returned WaitGroup finishes once every worker has
// stopped, which happens after the queue is closed and empty.
// Cancelling ctx aborts writes still in progress.
func StartWorkers(ctx context.Context, n int, q *Queue, writer BatchWriter, cfg WorkerConfig) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 1; i <= n; i++ {
		w := &Worker{id: i, writer: writer, cfg: cfg}
		wg.Go(func() { w.Run(ctx, q.Events()) })
	}
	return &wg
}

// Worker collects events into a batch and saves it when the batch is full,
// when the flush interval passes, or when the queue closes.
type Worker struct {
	id     int
	writer BatchWriter
	cfg    WorkerConfig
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

// persist saves one batch. It never returns an error: there is no retry yet
// (week 6), so a failed batch is logged as lost.
func (w *Worker) persist(ctx context.Context, batch []logs.LogEvent, reason string) {
	start := time.Now()
	if err := w.writer.WriteBatch(ctx, batch); err != nil {
		log.Printf("worker %d: LOST %d events (%s flush): %v", w.id, len(batch), reason, err)
		return
	}
	log.Printf("worker %d: saved %d events (%s flush) in %s",
		w.id, len(batch), reason, time.Since(start).Round(time.Microsecond))
}
