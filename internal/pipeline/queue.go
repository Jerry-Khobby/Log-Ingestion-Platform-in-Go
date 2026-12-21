package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// ErrQueueFull is returned when an event can't be queued in time.
var ErrQueueFull = errors.New("queue is full")

// ErrClosed is returned when an event arrives after the queue was closed.
var ErrClosed = fmt.Errorf("queue is closed: %w", logs.ErrShuttingDown)

// Queue holds accepted events until a worker picks them up.
type Queue struct {
	events  chan logs.LogEvent
	timeout time.Duration

	// mu stops Close from closing the channel while an Enqueue is sending on
	// it, which would panic. Enqueue calls share the read lock.
	mu     sync.RWMutex
	closed bool
}

// NewQueue makes a queue that holds up to capacity events.
func NewQueue(capacity int, timeout time.Duration) *Queue {
	return &Queue{
		events:  make(chan logs.LogEvent, capacity),
		timeout: timeout,
	}
}

// Enqueue adds an event. If the queue stays full for longer than the timeout,
// it gives up and returns ErrQueueFull instead of waiting forever.
// After Close it returns ErrClosed.
func (q *Queue) Enqueue(ctx context.Context, e logs.LogEvent) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return ErrClosed
	}

	timer := time.NewTimer(q.timeout)
	defer timer.Stop()

	select {
	case q.events <- e:
		return nil
	case <-timer.C:
		return ErrQueueFull
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the queue accepting events. It waits for in-flight Enqueue calls
// to finish. Workers can still read the events already queued, then they stop.
// Calling Close more than once is safe.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.events)
	}
}

// Events gives workers a receive-only view of the channel.
func (q *Queue) Events() <-chan logs.LogEvent { return q.events }

// Len is how many events are waiting right now.
func (q *Queue) Len() int { return len(q.events) }

// Cap is the most events the queue can hold.
func (q *Queue) Cap() int { return cap(q.events) }
