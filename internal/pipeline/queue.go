package pipeline

import (
	"context"
	"errors"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// ErrQueueFull is returned when an event can't be queued in time.
var ErrQueueFull = errors.New("queue is full")

// Queue holds accepted events until a worker picks them up.
type Queue struct {
	events  chan logs.LogEvent
	timeout time.Duration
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
func (q *Queue) Enqueue(ctx context.Context, e logs.LogEvent) error {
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

// Events gives workers a receive-only view of the channel.
func (q *Queue) Events() <-chan logs.LogEvent { return q.events }

// Len is how many events are waiting right now.
func (q *Queue) Len() int { return len(q.events) }

// Cap is the most events the queue can hold.
func (q *Queue) Cap() int { return cap(q.events) }