package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

var (
	errNetwork = errors.New("connection refused")
	errData    = fmt.Errorf("copying batch: %w", &pgconn.PgError{Code: "22P05"})
	errSchema  = fmt.Errorf("copying batch: %w", &pgconn.PgError{Code: "42P01"})
)

func TestClassify(t *testing.T) {
	tests := []struct {
		err  error
		want errClass
	}{
		{errNetwork, transient},
		{context.DeadlineExceeded, transient},
		{&pgconn.PgError{Code: "40P01"}, transient}, // deadlock
		{&pgconn.PgError{Code: "57P01"}, transient}, // admin shutdown
		{errData, permanentData},
		{&pgconn.PgError{Code: "23514"}, permanentData}, // check constraint
		{errSchema, permanentSchema},
	}
	for _, tt := range tests {
		if got := classify(tt.err); got != tt.want {
			t.Errorf("classify(%v) = %v, want %v", tt.err, got, tt.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	longest := func(n int64) int64 { return n - 1 }
	shortest := func(int64) int64 { return 0 }
	base, max := 200*time.Millisecond, 5*time.Second

	for attempt, want := range []time.Duration{200, 400, 800, 1600, 3200, 5000, 5000} {
		want *= time.Millisecond
		if got := backoff(attempt, base, max, longest); got != want {
			t.Errorf("attempt %d: longest wait = %v, want %v", attempt, got, want)
		}
	}
	if got := backoff(62, base, max, longest); got != max {
		t.Errorf("overflow: wait = %v, want %v", got, max)
	}
	if got := backoff(0, base, max, shortest); got <= 0 {
		t.Errorf("shortest wait = %v, want more than zero", got)
	}
}

// scriptedWriter asks decide what each call should return, and keeps what was saved.
type scriptedWriter struct {
	mu     sync.Mutex
	calls  int
	saved  []logs.LogEvent
	decide func(call int, batch []logs.LogEvent) error
}

func (s *scriptedWriter) WriteBatch(ctx context.Context, batch []logs.LogEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.decide != nil {
		if err := s.decide(s.calls, batch); err != nil {
			return err
		}
	}
	s.saved = append(s.saved, batch...)
	return nil
}

type fakeDeadLetters struct {
	events []logs.LogEvent
	err    error
}

func (f *fakeDeadLetters) RecordDeadLetter(ctx context.Context, e logs.LogEvent, cause error) error {
	if f.err != nil {
		return f.err
	}
	f.events = append(f.events, e)
	return nil
}

// runBatch pushes n events through one worker as a single batch. Events whose
// index is in bad have the message "bad".
func runBatch(ctx context.Context, t *testing.T, n int, sinks Sinks, bad ...int) {
	t.Helper()
	q := NewQueue(n, time.Second)
	for i := range n {
		e := event(i)
		for _, b := range bad {
			if i == b {
				e.Message = "bad"
			}
		}
		if err := q.Enqueue(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
	q.Close()
	StartWorkers(ctx, 1, q, sinks, WorkerConfig{
		BatchSize: n, FlushInterval: time.Hour,
		MaxAttempts: 4, RetryBaseDelay: 200 * time.Millisecond, RetryMaxDelay: 5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}).Wait()
}

func TestTransientErrorRetriesThenSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &scriptedWriter{decide: func(call int, _ []logs.LogEvent) error {
			if call <= 2 {
				return errNetwork
			}
			return nil
		}}
		failed := &scriptedWriter{}
		runBatch(t.Context(), t, 3, Sinks{Writer: w, Failed: failed})

		if w.calls != 3 || len(w.saved) != 3 || len(failed.saved) != 0 {
			t.Errorf("calls %d, saved %d, failed %d; want 3, 3, 0", w.calls, len(w.saved), len(failed.saved))
		}
	})
}

func TestRetriesExhaustedGoToFailedStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &scriptedWriter{decide: func(int, []logs.LogEvent) error { return errNetwork }}
		failed := &scriptedWriter{}
		runBatch(t.Context(), t, 3, Sinks{Writer: w, Failed: failed})

		if w.calls != 4 || len(failed.saved) != 3 {
			t.Errorf("calls %d, failed %d; want 4, 3", w.calls, len(failed.saved))
		}
	})
}

func TestSchemaErrorIsNotRetried(t *testing.T) {
	w := &scriptedWriter{decide: func(int, []logs.LogEvent) error { return errSchema }}
	failed := &scriptedWriter{}
	runBatch(t.Context(), t, 3, Sinks{Writer: w, Failed: failed})

	if w.calls != 1 || len(failed.saved) != 3 {
		t.Errorf("calls %d, failed %d; want 1, 3", w.calls, len(failed.saved))
	}
}

func rejectBad(_ int, batch []logs.LogEvent) error {
	for _, e := range batch {
		if e.Message == "bad" {
			return errData
		}
	}
	return nil
}

func TestBadEventsAreIsolated(t *testing.T) {
	w := &scriptedWriter{decide: rejectBad}
	dead, failed := &fakeDeadLetters{}, &scriptedWriter{}
	runBatch(t.Context(), t, 500, Sinks{Writer: w, DeadLetters: dead, Failed: failed}, 0, 321)

	if len(w.saved) != 498 || len(failed.saved) != 0 {
		t.Errorf("saved %d, failed %d; want 498, 0", len(w.saved), len(failed.saved))
	}
	if len(dead.events) != 2 || dead.events[0].ID != event(0).ID || dead.events[1].ID != event(321).ID {
		t.Errorf("dead letters = %+v, want events 0 and 321", dead.events)
	}
}

// A blip while a batch is being split must not record a bad event twice.
func TestBlipWhileIsolatingKeepsOneDeadLetter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &scriptedWriter{decide: func(call int, batch []logs.LogEvent) error {
			if call%3 == 0 {
				return errNetwork
			}
			return rejectBad(call, batch)
		}}
		dead, failed := &fakeDeadLetters{}, &scriptedWriter{}
		runBatch(t.Context(), t, 16, Sinks{Writer: w, DeadLetters: dead, Failed: failed}, 2)

		if len(w.saved) != 15 || len(dead.events) != 1 || len(failed.saved) != 0 {
			t.Errorf("saved %d, dead %d, failed %d; want 15, 1, 0", len(w.saved), len(dead.events), len(failed.saved))
		}
	})
}

func TestUnrecordedDeadLetterGoesToFailedStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &scriptedWriter{decide: rejectBad}
		failed := &scriptedWriter{}
		runBatch(t.Context(), t, 4, Sinks{Writer: w, DeadLetters: &fakeDeadLetters{err: errNetwork}, Failed: failed}, 1)

		if len(w.saved) != 3 || len(failed.saved) != 1 || failed.saved[0].ID != event(1).ID {
			t.Errorf("saved %d, failed %+v; want 3, and event 1", len(w.saved), failed.saved)
		}
	})
}

// When shutdown runs out of time, a worker waiting to retry stops at once.
func TestCancelDuringBackoffGoesToFailedStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		w := &scriptedWriter{decide: func(int, []logs.LogEvent) error {
			cancel()
			return errNetwork
		}}
		failed := &scriptedWriter{}
		runBatch(ctx, t, 3, Sinks{Writer: w, Failed: failed})

		if w.calls != 1 || len(failed.saved) != 3 {
			t.Errorf("calls %d, failed %d; want 1, 3", w.calls, len(failed.saved))
		}
	})
}
