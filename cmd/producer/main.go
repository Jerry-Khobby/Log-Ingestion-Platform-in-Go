package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"time"
)

// event is what the producer sends. It mirrors the JSON the server expects.
type event struct {
	ServiceName    string         `json:"service_name"`
	Severity       string         `json:"severity"`
	Message        string         `json:"message"`
	EventTimestamp time.Time      `json:"event_timestamp"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

// template is one kind of log line a fake application might write.
type template struct {
	service  string
	severity string
	message  string
}

var templates = []template{
	{"payment-service", "INFO", "Payment initiated"},
	{"payment-service", "INFO", "Payment processed"},
	{"payment-service", "ERROR", "Payment processing failed"},
	{"auth-service", "INFO", "User logged in"},
	{"auth-service", "WARNING", "Failed login attempt"},
	{"auth-service", "DEBUG", "Token refreshed"},
	{"inventory-service", "INFO", "Stock updated"},
	{"inventory-service", "WARNING", "Item out of stock"},
	{"order-service", "INFO", "Order created"},
	{"order-service", "FATAL", "Order database unreachable"},
}

func main() {
	url := flag.String("url", "http://localhost:8080/api/v1/logs", "ingestion endpoint")
	rate := flag.Int("rate", 2, "events per second")
	count := flag.Int("count", 0, "how many events to send (0 = until Ctrl+C)")
	apiKey := flag.String("api-key", os.Getenv("API_KEY"), "API key to send, if the server needs one (default $API_KEY)")
	flag.Parse()

	if *rate < 1 {
		log.Fatal("-rate must be at least 1")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	ticker := time.NewTicker(time.Second / time.Duration(*rate))
	defer ticker.Stop()

	log.Printf("producing %d events/s to %s (Ctrl+C to stop)", *rate, *url)

	for sent := 0; *count == 0 || sent < *count; sent++ {
		<-ticker.C // wait for the next tick

		t := templates[rand.IntN(len(templates))]
		e := event{
			ServiceName:    t.service,
			Severity:       t.severity,
			Message:        t.message,
			EventTimestamp: time.Now().UTC(),
			Metadata: map[string]any{
				"request_id": fmt.Sprintf("req-%06d", rand.IntN(1_000_000)),
				"user_id":    rand.IntN(5000),
			},
		}

		body, err := json.Marshal(e)
		if err != nil {
			log.Fatalf("encoding event: %v", err)
		}

		req, err := http.NewRequest(http.MethodPost, *url, bytes.NewReader(body))
		if err != nil {
			log.Fatalf("building request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if *apiKey != "" {
			req.Header.Set("X-API-Key", *apiKey)
		}
		resp, err := client.Do(req)
		if err != nil {
			log.Printf("send failed: %v", err)
			continue
		}
		_ = resp.Body.Close() // nothing to do if closing fails; the status is all we need

		log.Printf("sent %-7s %-17s %-27s -> %d", e.Severity, e.ServiceName, e.Message, resp.StatusCode)
	}
}
