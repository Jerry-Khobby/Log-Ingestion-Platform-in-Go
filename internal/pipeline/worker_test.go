package pipeline

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// fakeWriter records every batch it is given.
type fakeWriter struct {
	mu      sync.Mutex
	batches [][]logs.LogEvent
	delay   time.Duration
}

func (f *fakeWriter) WriteBatch(ctx context.Context, batch []logs.LogEvent) error {
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, batch)
	return nil
}

// sizes returns the length of each batch written so far.
func (f *fakeWriter) sizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	var s []int
	for _, b := range f.batches {
		s = append(s, len(b))
	}
	return s
}

func event(i int) logs.LogEvent {
	return logs.LogEvent{ID: fmt.Sprintf("event-%06d", i), ServiceName: "test", Message: "hi"}
}

// startOne runs a single worker on a fresh queue.
func startOne(w *fakeWriter, cfg WorkerConfig) (*Queue, *sync.WaitGroup) {
	q := NewQueue(1000, time.Second)
	return q, StartWorkers(context.Background(), 1, q, Sinks{Writer: w}, cfg)
}

func enqueue(t *testing.T, q *Queue, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		if err := q.Enqueue(context.Background(), event(i)); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
}

func equal(a, b []int) bool { return fmt.Sprint(a) == fmt.Sprint(b) }

func TestSizeFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &fakeWriter{}
		q, wg := startOne(w, WorkerConfig{WriteTimeout: time.Minute, BatchSize: 3, FlushInterval: time.Hour})

		enqueue(t, q, 0, 7)
		synctest.Wait() // let the worker take everything it can

		// Two full batches go straight away, without waiting for the timer.
		if got := w.sizes(); !equal(got, []int{3, 3}) {
			t.Fatalf("batches = %v, want [3 3]", got)
		}

		q.Close()
		wg.Wait()
		if got := w.sizes(); !equal(got, []int{3, 3, 1}) {
			t.Errorf("after close: batches = %v, want [3 3 1]", got)
		}
	})
}

func TestTimerFlushesPartialBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &fakeWriter{}
		q, wg := startOne(w, WorkerConfig{WriteTimeout: time.Minute, BatchSize: 500, FlushInterval: 5 * time.Second})

		enqueue(t, q, 0, 3)
		time.Sleep(4 * time.Second) // fake clock: returns instantly
		synctest.Wait()
		if got := w.sizes(); len(got) != 0 {
			t.Fatalf("before the interval: batches = %v, want none", got)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		if got := w.sizes(); !equal(got, []int{3}) {
			t.Fatalf("after the interval: batches = %v, want [3]", got)
		}

		q.Close()
		wg.Wait()
	})
}

func TestShutdownFlushesPartialBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &fakeWriter{}
		q, wg := startOne(w, WorkerConfig{WriteTimeout: time.Minute, BatchSize: 500, FlushInterval: time.Hour})

		enqueue(t, q, 0, 3)
		q.Close()
		wg.Wait()

		if got := w.sizes(); !equal(got, []int{3}) {
			t.Fatalf("batches = %v, want [3]", got)
		}
	})
}

// Many senders and workers at once: every accepted event is written exactly once.
func TestConcurrentProducersNoLossNoDupes(t *testing.T) {
	const senders, perSender = 100, 100

	w := &fakeWriter{delay: time.Millisecond}
	q := NewQueue(500, 5*time.Second)
	wg := StartWorkers(context.Background(), 8, q, Sinks{Writer: w}, WorkerConfig{WriteTimeout: time.Minute, BatchSize: 50, FlushInterval: 10 * time.Millisecond})

	var send sync.WaitGroup
	for s := range senders {
		send.Go(func() {
			enqueue(t, q, s*perSender, (s+1)*perSender)
		})
	}
	send.Wait()
	q.Close()
	wg.Wait()

	seen := make(map[string]bool)
	for _, b := range w.batches {
		for _, e := range b {
			if seen[e.ID] {
				t.Fatalf("event %s written twice", e.ID)
			}
			seen[e.ID] = true
		}
	}
	if len(seen) != senders*perSender {
		t.Fatalf("wrote %d unique events, want %d", len(seen), senders*perSender)
	}
}
