package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/config"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/storage"
)

// Together these must stay under stop_grace_period in docker-compose.yml (30s),
// or Docker kills the server before it has finished.
const (
	httpShutdownTimeout = 5 * time.Second
	drainTimeout        = 20 * time.Second
	abortTimeout        = 3 * time.Second // to write what is left to the failed-batch file
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	sinks, reader, closeStorage, err := openStorage(cfg)
	if err != nil {
		log.Fatalf("storage: %v", err)
	}

	queue := pipeline.NewQueue(cfg.QueueCapacity, cfg.EnqueueTimeout)

	// Cancelling writeCtx aborts database writes if shutdown runs out of time.
	// Workers then send everything left to the failed-batch file.
	writeCtx, cancelWrites := context.WithCancel(context.Background())
	defer cancelWrites()
	workers := pipeline.StartWorkers(writeCtx, cfg.WorkerCount, queue, sinks, pipeline.WorkerConfig{
		BatchSize:      cfg.BatchSize,
		FlushInterval:  cfg.FlushInterval,
		MaxAttempts:    cfg.MaxAttempts,
		RetryBaseDelay: cfg.RetryBaseDelay,
		RetryMaxDelay:  cfg.RetryMaxDelay,
		WriteTimeout:   cfg.DBWriteTimeout,
	})

	go reportQueue(queue)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	logs.NewHandler(queue).Routes(mux)
	if reader != nil {
		logs.NewReadHandler(reader).Routes(mux)
	} else {
		log.Println("GET /api/v1/logs is off: reading events back needs STORAGE=postgres")
	}

	addr := ":" + cfg.Port
	log.Printf("listening on %s with %d workers, queue capacity %d, batches of %d or every %s",
		addr, cfg.WorkerCount, cfg.QueueCapacity, cfg.BatchSize, cfg.FlushInterval)

	// ctx is cancelled by Ctrl+C or by SIGTERM, which `docker stop` sends.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	stop() // a second Ctrl+C now quits immediately
	shutdown(srv, queue, workers, cancelWrites)
	closeStorage() // only after the workers have finished saving
}

// openStorage builds the storage that cfg.Storage asks for, and a function
// that releases it. The reader is nil for file storage, which is write-only.
func openStorage(cfg config.Config) (pipeline.Sinks, logs.LogReader, func(), error) {
	none := pipeline.Sinks{}

	// Always a file, so batches still have somewhere to go when the database is down.
	failed, err := storage.NewFileWriter(filepath.Join(cfg.DataDir, "failed"))
	if err != nil {
		return none, nil, nil, err
	}

	if cfg.Storage == "postgres" {
		w, err := storage.NewPostgresWriter(context.Background(), cfg.DatabaseURL,
			cfg.DBMaxConnections, storage.InsertStrategy(cfg.InsertStrategy))
		if err != nil {
			return none, nil, nil, err
		}
		log.Printf("saving to postgres (%s inserts, up to %d connections)", cfg.InsertStrategy, cfg.DBMaxConnections)
		return pipeline.Sinks{Writer: w, DeadLetters: w, Failed: failed}, w.Reader(), w.Close, nil
	}

	w, err := storage.NewFileWriter(cfg.DataDir)
	if err != nil {
		return none, nil, nil, err
	}
	log.Printf("saving to JSONL files in %s", cfg.DataDir)
	return pipeline.Sinks{Writer: w, Failed: failed}, nil, func() {}, nil
}

// shutdown stops the server without losing accepted events. The order matters:
// finish open requests, close the queue, then let the workers empty it and
// save their last batches.
func shutdown(srv *http.Server, queue *pipeline.Queue, workers *sync.WaitGroup, cancelWrites context.CancelFunc) {
	log.Printf("shutting down, %d events waiting", queue.Len())

	ctx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("http shutdown: %v", err)
	}

	queue.Close()

	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Println("shutdown complete, queue is empty")
	case <-time.After(drainTimeout):
		log.Printf("shutdown is taking too long, sending %d waiting events to the failed-batch file", queue.Len())
		cancelWrites()
		select {
		case <-done:
			log.Println("shutdown complete, queue is empty")
		case <-time.After(abortTimeout):
			log.Printf("shutdown timed out, %d waiting events lost", queue.Len())
		}
	}
}

// reportQueue prints how full the queue is every 2 seconds.
func reportQueue(q *pipeline.Queue) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		log.Printf("queue: %d / %d waiting", q.Len(), q.Cap())
	}
}