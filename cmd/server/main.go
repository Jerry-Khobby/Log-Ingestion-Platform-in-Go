package main

import (
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/config"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/pipeline"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	queue := pipeline.NewQueue(cfg.QueueCapacity, cfg.EnqueueTimeout)
	pipeline.StartWorkers(cfg.WorkerCount, queue)

	go reportQueue(queue)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	logs.NewHandler(queue).Routes(mux)

	addr := ":" + cfg.Port
	log.Printf("listening on %s with %d workers, queue capacity %d",
		addr, cfg.WorkerCount, cfg.QueueCapacity)
	log.Fatal(http.ListenAndServe(addr, mux))
}

// reportQueue prints how full the queue is every 2 seconds.
func reportQueue(q *pipeline.Queue) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		log.Printf("queue: %d / %d waiting", q.Len(), q.Cap())
	}
}