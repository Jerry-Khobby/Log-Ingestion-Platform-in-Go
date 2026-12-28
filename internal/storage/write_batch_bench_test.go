package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/fakelogs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// BenchmarkWriteBatch measures how fast each insert strategy saves batches of
// realistic events, straight to Postgres with no HTTP or queue in the way.
// Each iteration writes one new batch into a table with the real indexes.
//
//	TEST_DATABASE_URL=postgres://logs:logs@localhost:5432/logs?sslmode=disable \
//	  go test ./internal/storage -run '^$' -bench WriteBatch -benchtime 20x -count 3
//
// docs/benchmarks.md has the results.
func BenchmarkWriteBatch(b *testing.B) {
	for _, strategy := range Strategies {
		for _, size := range []int{1, 50, 500, 2500} {
			b.Run(fmt.Sprintf("strategy=%s/batch=%d", strategy, size), func(b *testing.B) {
				benchmarkWriteBatch(b, strategy, size)
			})
		}
	}
}

func benchmarkWriteBatch(b *testing.B, strategy InsertStrategy, size int) {
	w, conn := newTestWriter(b, strategy)
	ctx := context.Background()
	gen := fakelogs.New(uint64(size))
	batch := make([]logs.LogEvent, size)

	b.ResetTimer()
	for range b.N {
		// Making the events isn't what's being measured.
		b.StopTimer()
		now := time.Now().UTC()
		for i := range batch {
			e := gen.Event(now)
			e.ID = uuid.Must(uuid.NewV7()).String()
			e.IngestedAt = now
			batch[i] = e
		}
		b.StartTimer()

		if err := w.WriteBatch(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	b.ReportMetric(float64(size*b.N)/b.Elapsed().Seconds(), "events/s")
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(size*b.N), "µs/event")
	if n := count(b, conn); n != size*b.N {
		b.Fatalf("rows = %d, want %d", n, size*b.N)
	}
}
