package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/config"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/health"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logging"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/metrics"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/middleware"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/storage"
)

// Together with SHUTDOWN_DELAY these must stay under stop_grace_period in docker-compose.yml (30s),
// or Docker kills the server before it has finished.
const (
	httpShutdownTimeout = 5 * time.Second
	drainTimeout        = 20 * time.Second
	abortTimeout        = 3 * time.Second // to write what is left to the failed-batch file
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fatal("invalid configuration", err)
	}

	// Every log line goes through this logger, including ones written with the
	// standard log package, such as those from libraries.
	logger, err := logging.New(os.Stdout, cfg.LogFormat, cfg.LogLevel)
	if err != nil {
		fatal("invalid configuration", err)
	}
	slog.SetDefault(logger)

	store, err := openStorage(cfg)
	if err != nil {
		fatal("could not open storage", err)
	}

	failedBatches := pipeline.NewFailedBatches(cfg.FailedBatchCapacity)
	store.sinks.History = failedBatches

	queue := pipeline.NewQueue(cfg.QueueCapacity, cfg.EnqueueTimeout)
	metrics.RegisterQueue(queue.Len, queue.Cap())
	if store.pool != nil {
		metrics.RegisterPool(store.pool)
	}

	// Cancelling writeCtx aborts database writes if shutdown runs out of time.
	// Workers then send everything left to the failed-batch file.
	writeCtx, cancelWrites := context.WithCancel(context.Background())
	defer cancelWrites()
	workers := pipeline.StartWorkers(writeCtx, cfg.WorkerCount, queue, store.sinks, pipeline.WorkerConfig{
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
		_, _ = fmt.Fprintln(w, "ok") // a client that hung up needs no answer
	})
	readiness := health.NewReadiness(store.ping, func() float64 {
		return float64(queue.Len()) / float64(queue.Cap())
	})
	mux.Handle("GET /ready", readiness)
	mux.Handle("GET /metrics", metrics.Handler())

	// Everything under /api/v1 needs an API key when keys are configured.
	var api middleware.Router = mux
	if len(cfg.APIKeys) > 0 {
		auth := middleware.NewAuth(cfg.APIKeys, cfg.RateLimitRPS, cfg.RateLimitBurst)
		api = middleware.Protect(mux, auth.Wrap)
		slog.Info("API key auth is on", "clients", len(cfg.APIKeys),
			"rate_limit_rps", cfg.RateLimitRPS, "rate_limit_burst", cfg.RateLimitBurst)
	} else {
		slog.Warn("API key auth is off: anyone who can reach the server can use the API; set API_KEYS to require keys")
	}
	api.Handle("GET /api/v1/failed-batches", failedBatches)
	logs.NewHandler(queue, logs.Limits{
		MaxBodyBytes:     int64(cfg.MaxBodyBytes),
		MaxMessageBytes:  cfg.MaxMessageBytes,
		MaxMetadataBytes: cfg.MaxMetadataBytes,
		MaxBulkEvents:    cfg.MaxBulkEvents,
	}).Routes(api)
	if store.reader != nil {
		logs.NewReadHandler(store.reader).Routes(api)
	} else {
		slog.Info("GET /api/v1/logs is off: reading events back needs STORAGE=postgres")
	}

	addr := ":" + cfg.Port
	slog.Info("listening",
		"addr", addr,
		"workers", cfg.WorkerCount,
		"queue_capacity", cfg.QueueCapacity,
		"batch_size", cfg.BatchSize,
		"flush_interval", cfg.FlushInterval.String(),
		"log_level", cfg.LogLevel)

	// ctx is cancelled by Ctrl+C or by SIGTERM, which `docker stop` sends.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Outermost first: the ID exists before anything logs, and panics are
	// caught inside, so the access log and metrics still see the 500.
	handler := middleware.RequestID(middleware.AccessLog(metrics.InstrumentHTTP(middleware.Recover(mux))))
	srv := &http.Server{Addr: addr, Handler: handler, ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn)}
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			fatal("http server stopped", err)
		}
	}()

	<-ctx.Done()
	stop() // a second Ctrl+C now quits immediately

	// Say "not ready" first, so a load balancer can stop sending traffic while
	// the server still answers.
	readiness.SetShuttingDown()
	if cfg.ShutdownDelay > 0 {
		slog.Info("not ready, waiting before shutting down", "delay", cfg.ShutdownDelay.String())
		time.Sleep(cfg.ShutdownDelay)
	}
	shutdown(srv, queue, workers, cancelWrites)
	store.close() // only after the workers have finished saving
}

// store is the storage the server uses. reader and ping are nil for file
// storage, which is write-only and has no connection to check.
type store struct {
	sinks  pipeline.Sinks
	reader logs.LogReader
	ping   func(context.Context) error
	pool   func() (int32, time.Duration) // connection pool stats; nil for file storage
	close  func()
}

// openStorage builds the storage that cfg.Storage asks for.
func openStorage(cfg config.Config) (store, error) {
	// Always a file, so batches still have somewhere to go when the database is down.
	failed, err := storage.NewFileWriter(filepath.Join(cfg.DataDir, "failed"))
	if err != nil {
		return store{}, err
	}

	if cfg.Storage == "postgres" {
		w, err := storage.NewPostgresWriter(context.Background(), cfg.DatabaseURL,
			cfg.DBMaxConnections, storage.InsertStrategy(cfg.InsertStrategy))
		if err != nil {
			return store{}, err
		}
		slog.Info("saving to postgres", "insert_strategy", cfg.InsertStrategy, "max_connections", cfg.DBMaxConnections)
		if !storage.InsertStrategy(cfg.InsertStrategy).RetrySafe() {
			slog.Warn("this insert strategy is not safe to retry: if a write is retried after it was saved, "+
				"the whole batch is rejected and its events become dead letters; use it only for benchmarks",
				"insert_strategy", cfg.InsertStrategy)
		}
		return store{
			sinks:  pipeline.Sinks{Writer: w, DeadLetters: w, Failed: failed},
			reader: w.Reader(),
			ping:   w.Ping,
			pool:   w.PoolStats,
			close:  w.Close,
		}, nil
	}

	w, err := storage.NewFileWriter(cfg.DataDir)
	if err != nil {
		return store{}, err
	}
	slog.Info("saving to JSONL files", "dir", cfg.DataDir)
	return store{sinks: pipeline.Sinks{Writer: w, Failed: failed}, close: func() {}}, nil
}

// shutdown stops the server without losing accepted events. The order matters:
// finish open requests, close the queue, then let the workers empty it and
// save their last batches.
func shutdown(srv *http.Server, queue *pipeline.Queue, workers *sync.WaitGroup, cancelWrites context.CancelFunc) {
	slog.Info("shutting down", "waiting_events", queue.Len())

	ctx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		slog.Error("http shutdown failed", "error", err)
	}

	queue.Close()

	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("shutdown complete, queue is empty")
	case <-time.After(drainTimeout):
		slog.Warn("shutdown is taking too long, sending waiting events to the failed-batch file", "waiting_events", queue.Len())
		cancelWrites()
		select {
		case <-done:
			slog.Info("shutdown complete, queue is empty")
		case <-time.After(abortTimeout):
			slog.Error("shutdown timed out, waiting events lost", "lost_events", queue.Len())
		}
	}
}

// reportQueue logs how full the queue is every 2 seconds, at debug level.
// The queue_depth metric shows the same without the noise.
func reportQueue(q *pipeline.Queue) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		slog.Debug("queue", "waiting", q.Len(), "capacity", q.Cap())
	}
}

// fatal logs an error that stops the server, then exits. Before the
// configured logger exists, slog's default writes it as plain text.
func fatal(msg string, err error) {
	slog.Error(msg, "error", err)
	os.Exit(1)
}
