package main

import (
	"context"
	"fmt"
	"log"
	"net/http"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// printQueue is a temporary stand-in for the real queue (week 2).
// It satisfies logs.Enqueuer by printing each event.
type printQueue struct{}

func (printQueue) Enqueue(ctx context.Context, e logs.LogEvent) error {
	log.Printf("received %s from %s: [%s] %s", e.ID, e.ServiceName, e.Severity, e.Message)
	return nil
}

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})

	handler := logs.NewHandler(printQueue{})
	handler.Routes(mux)

	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}