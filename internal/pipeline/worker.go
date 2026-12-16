package pipeline

import (
	"log"
	"sync"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// StartWorkers launches n goroutines that read events from the queue.
// The returned WaitGroup finishes once every worker has stopped (used in week 5).
func StartWorkers(n int, q *Queue) *sync.WaitGroup {
	var wg sync.WaitGroup

	for i := 1; i <= n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(id, q.Events())
		}(i)
	}

	return &wg
}

func runWorker(id int, events <-chan logs.LogEvent) {
	for e := range events {
		log.Printf("worker %d processed %s [%s] %s: %s",
			id, e.ID[:8], e.Severity, e.ServiceName, e.Message)

		// Pretend saving takes time, so you can watch the queue fill up.
		// Week 3 replaces this with real batching.
		time.Sleep(50 * time.Millisecond)
	}
	log.Printf("worker %d: queue closed, stopping", id)
}