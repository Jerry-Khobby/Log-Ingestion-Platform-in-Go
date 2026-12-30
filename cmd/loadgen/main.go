// Command loadgen sends realistic log events to the server at a fixed rate and
// reports throughput, latency and whether every accepted event was saved.
//
// It uses an open workload model: requests go out on schedule whether or not
// earlier ones have been answered, and latency is measured from when each
// request was due, not from when it was actually sent. A closed model (send,
// wait for the reply, send again) slows down with the server and hides its
// latency, a flaw called coordinated omission.
//
//	go run ./cmd/loadgen -rate 500 -duration 30s -warmup 5s
//	go run ./cmd/loadgen -rate 50 -bulk 100 -duration 30s   # 5,000 events/s in bulk
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/fakelogs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

type options struct {
	url           string
	rate          float64
	duration      time.Duration
	warmup        time.Duration
	bulk          int
	apiKey        string
	maxInFlight   int
	timeout       time.Duration
	seed          uint64
	verify        bool
	verifyTimeout time.Duration
	databaseURL   string
	jsonOut       string
	label         string
	serverStats   bool
}

func main() {
	var o options
	flag.StringVar(&o.url, "url", "http://localhost:8080", "server base URL")
	flag.Float64Var(&o.rate, "rate", 100, "requests per second")
	flag.DurationVar(&o.duration, "duration", 30*time.Second, "how long to send, including the warm-up")
	flag.DurationVar(&o.warmup, "warmup", 0, "time at the start whose requests are sent but not measured")
	flag.IntVar(&o.bulk, "bulk", 0, "events per request using the bulk endpoint (0 = one event per request)")
	flag.StringVar(&o.apiKey, "api-key", os.Getenv("API_KEY"), "API key, if the server needs one (default $API_KEY)")
	flag.IntVar(&o.maxInFlight, "max-in-flight", 2000, "requests allowed in flight at once; past this, due requests are skipped and counted")
	flag.DurationVar(&o.timeout, "timeout", 10*time.Second, "time limit per request")
	flag.Uint64Var(&o.seed, "seed", 1, "seed for the fake events")
	flag.BoolVar(&o.verify, "verify", true, "afterwards, check from /metrics that every accepted event was saved")
	flag.DurationVar(&o.verifyTimeout, "verify-timeout", 30*time.Second, "how long to wait for accepted events to be saved")
	flag.StringVar(&o.databaseURL, "database-url", "", "if set, also count rows in the logs table before and after")
	flag.StringVar(&o.jsonOut, "json", "", "also write the results to this JSON file")
	flag.StringVar(&o.label, "label", "", "name for this run, copied into the JSON results")
	flag.BoolVar(&o.serverStats, "server-stats", true, "read throughput, lag, CPU and memory from the server's /metrics during the measured part")
	flag.Parse()

	if o.rate <= 0 || o.duration <= 0 || o.warmup < 0 || o.warmup >= o.duration || o.bulk < 0 || o.maxInFlight < 1 {
		log.Fatal("need -rate > 0, -duration > 0, 0 <= -warmup < -duration, -bulk >= 0 and -max-in-flight >= 1")
	}
	if err := run(o); err != nil {
		log.Fatal(err)
	}
}

// result is what one request produced.
type result struct {
	measured bool
	status   int // 0 when the request failed before getting a response
	accepted int // events the server accepted
	latency  time.Duration
}

// Report is the summary, also written as JSON with -json.
type Report struct {
	Label            string         `json:"label,omitempty"`
	Endpoint         string         `json:"endpoint"`
	TargetRate       float64        `json:"target_requests_per_second"`
	EventsPerRequest int            `json:"events_per_request"`
	Duration         string         `json:"duration"`
	Warmup           string         `json:"warmup"`
	Sent             int            `json:"requests_sent"`
	Skipped          int            `json:"requests_skipped"`
	Measured         int            `json:"requests_measured"`
	RequestsPerSec   float64        `json:"measured_requests_per_second"`
	AcceptedPerSec   float64        `json:"measured_events_accepted_per_second"`
	Statuses         map[string]int `json:"statuses"`
	LatencyMs        map[string]any `json:"latency_ms"`
	AcceptedEvents   int            `json:"events_accepted"`
	Server           *ServerStats   `json:"server,omitempty"`
	Verify           *Verification  `json:"verify,omitempty"`
}

// Verification compares what the client saw with what the server saved.
type Verification struct {
	ServerAccepted float64 `json:"server_accepted"`
	ServerSaved    float64 `json:"server_saved"`
	ServerFailed   float64 `json:"server_failed"`
	ServerLost     float64 `json:"server_lost"`
	RowsAdded      *int64  `json:"rows_added,omitempty"`
	OK             bool    `json:"ok"`
	Problem        string  `json:"problem,omitempty"`
}

func run(o options) error {
	endpoint := strings.TrimRight(o.url, "/") + "/api/v1/logs"
	if o.bulk > 0 {
		endpoint += "/bulk"
	}
	client := &http.Client{
		Timeout: o.timeout,
		Transport: &http.Transport{
			MaxIdleConns:        o.maxInFlight,
			MaxIdleConnsPerHost: o.maxInFlight,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	var before counters
	var rowsBefore int64
	if o.verify {
		var err error
		if before, err = readCounters(client, o.url); err != nil {
			return fmt.Errorf("reading /metrics before the run: %w", err)
		}
		if o.databaseURL != "" {
			if rowsBefore, err = countRows(o.databaseURL); err != nil {
				return fmt.Errorf("counting rows before the run: %w", err)
			}
		}
	}

	mode := "one event per request"
	if o.bulk > 0 {
		mode = fmt.Sprintf("%d events per bulk request", o.bulk)
	}
	log.Printf("sending %.0f requests/s (%s) to %s for %s, measuring after %s",
		o.rate, mode, endpoint, o.duration, o.warmup)

	var watch *watcher
	if o.serverStats {
		watch = startWatching(client, o.url, o.warmup)
	}
	results, skipped := send(o, client, endpoint)
	rep := summarise(o, endpoint, results, skipped)
	rep.Label = o.label
	if watch != nil {
		rep.Server = watch.stop()
	}

	if o.verify {
		rep.Verify = verify(o, client, before, rowsBefore, rep.AcceptedEvents)
	}
	printReport(rep)

	if o.jsonOut != "" {
		data, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(o.jsonOut, append(data, '\n'), 0o644); err != nil {
			return err
		}
	}
	if rep.Verify != nil && !rep.Verify.OK {
		return errors.New("verification failed: " + rep.Verify.Problem)
	}
	return nil
}

// send dispatches requests on schedule. Request i is due at start + i/rate.
// If the dispatcher falls behind, it sends late requests at once; their
// latency still counts from when they were due.
func send(o options, client *http.Client, endpoint string) ([]result, int) {
	gen := fakelogs.New(o.seed)
	inFlight := make(chan struct{}, o.maxInFlight)
	var (
		mu      sync.Mutex
		results []result
		wg      sync.WaitGroup
		skipped int
	)

	start := time.Now()
	measureFrom := start.Add(o.warmup)
	end := start.Add(o.duration)
	for i := 0; ; i++ {
		due := start.Add(time.Duration(float64(i) / o.rate * float64(time.Second)))
		if !due.Before(end) {
			break
		}
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}

		select {
		case inFlight <- struct{}{}:
		default:
			skipped++ // waiting for a free slot would make this a closed model
			continue
		}

		body := makeBody(gen, o.bulk, due)
		measured := !due.Before(measureFrom)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-inFlight }()
			r := post(client, endpoint, o.apiKey, body, o.bulk > 0)
			r.measured = measured
			r.latency = time.Since(due)
			mu.Lock()
			results = append(results, r)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return results, skipped
}

// wireEvent is what a client sends: no id or ingested_at, which the server sets.
type wireEvent struct {
	ServiceName    string         `json:"service_name"`
	Severity       logs.Severity  `json:"severity"`
	Message        string         `json:"message"`
	EventTimestamp time.Time      `json:"event_timestamp"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

func toWire(e logs.LogEvent) wireEvent {
	return wireEvent{e.ServiceName, e.Severity, e.Message, e.EventTimestamp, e.Metadata}
}

func makeBody(gen *fakelogs.Generator, bulk int, at time.Time) []byte {
	var v any
	if bulk == 0 {
		v = toWire(gen.Event(at))
	} else {
		events := make([]wireEvent, bulk)
		for i := range events {
			events[i] = toWire(gen.Event(at))
		}
		v = struct {
			Events []wireEvent `json:"events"`
		}{events}
	}
	body, err := json.Marshal(v)
	if err != nil {
		log.Fatalf("encoding events: %v", err) // can't happen with generated events
	}
	return body
}

func post(client *http.Client, endpoint, apiKey string, body []byte, bulk bool) result {
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return result{}
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return result{}
	}
	defer func() { _ = resp.Body.Close() }()

	r := result{status: resp.StatusCode}
	switch {
	case !bulk && resp.StatusCode == http.StatusAccepted:
		r.accepted = 1
	case bulk && (resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusUnprocessableEntity || resp.StatusCode == http.StatusServiceUnavailable):
		var summary struct {
			Accepted int `json:"accepted"`
		}
		if json.NewDecoder(resp.Body).Decode(&summary) == nil {
			r.accepted = summary.Accepted
		}
	}
	_, _ = io.Copy(io.Discard, resp.Body) // so the connection can be reused
	return r
}

func summarise(o options, endpoint string, results []result, skipped int) Report {
	rep := Report{
		Endpoint:         endpoint,
		TargetRate:       o.rate,
		EventsPerRequest: max(o.bulk, 1),
		Duration:         o.duration.String(),
		Warmup:           o.warmup.String(),
		Sent:             len(results),
		Skipped:          skipped,
		Statuses:         map[string]int{},
		LatencyMs:        map[string]any{},
	}
	var latencies []float64
	acceptedMeasured := 0
	for _, r := range results {
		rep.AcceptedEvents += r.accepted
		if !r.measured {
			continue
		}
		rep.Measured++
		acceptedMeasured += r.accepted
		key := strconv.Itoa(r.status)
		if r.status == 0 {
			key = "error"
		}
		rep.Statuses[key]++
		latencies = append(latencies, float64(r.latency.Microseconds())/1000)
	}

	window := (o.duration - o.warmup).Seconds()
	rep.RequestsPerSec = round(float64(rep.Measured)/window, 1)
	rep.AcceptedPerSec = round(float64(acceptedMeasured)/window, 1)
	if len(latencies) > 0 {
		slices.Sort(latencies)
		for _, p := range []float64{50, 90, 95, 99, 99.9} {
			rep.LatencyMs["p"+strings.TrimSuffix(strconv.FormatFloat(p, 'f', 1, 64), ".0")] = round(percentile(latencies, p), 2)
		}
		rep.LatencyMs["max"] = round(latencies[len(latencies)-1], 2)
	}
	return rep
}

// percentile uses the nearest-rank method on sorted values.
func percentile(sorted []float64, p float64) float64 {
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[max(rank-1, 0)]
}

func round(v float64, places int) float64 {
	f := math.Pow(10, float64(places))
	return math.Round(v*f) / f
}

// counters are the server's running totals from /metrics.
type counters struct {
	accepted, saved, failed, lost float64
}

func readCounters(client *http.Client, base string) (counters, error) {
	m, err := readMetrics(client, base)
	if err != nil {
		return counters{}, err
	}
	return counters{
		accepted: m["logs_accepted_total"],
		saved:    m["logs_persisted_total"],
		failed:   m["failed_events_total"],
		lost:     m["lost_events_total"],
	}, nil
}

// metrics maps each sample in the Prometheus text format, labels included
// (for example `batch_size_bucket{le="500"}`), to its value.
type metrics map[string]float64

func readMetrics(client *http.Client, base string) (metrics, error) {
	resp, err := client.Get(strings.TrimRight(base, "/") + "/metrics")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	return parseMetrics(resp.Body)
}

func parseMetrics(r io.Reader) (metrics, error) {
	m := metrics{}
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		// The value follows the last space; label values may contain spaces.
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			return nil, fmt.Errorf("reading %q: %w", line, err)
		}
		m[line[:i]] = v
	}
	return m, sc.Err()
}

func countRows(url string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close(ctx) }()
	var n int64
	err = conn.QueryRow(ctx, "SELECT count(*) FROM logs").Scan(&n)
	return n, err
}

// verify waits until the server has dealt with every event it accepted, then
// checks that none was lost. It assumes nothing else sent events meanwhile.
func verify(o options, client *http.Client, before counters, rowsBefore int64, clientAccepted int) *Verification {
	v := &Verification{}
	deadline := time.Now().Add(o.verifyTimeout)
	for {
		after, err := readCounters(client, o.url)
		if err != nil {
			v.Problem = "reading /metrics: " + err.Error()
			return v
		}
		v.ServerAccepted = after.accepted - before.accepted
		v.ServerSaved = after.saved - before.saved
		v.ServerFailed = after.failed - before.failed
		v.ServerLost = after.lost - before.lost
		if v.ServerSaved+v.ServerFailed+v.ServerLost >= v.ServerAccepted || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	switch {
	case v.ServerAccepted != float64(clientAccepted):
		v.Problem = fmt.Sprintf("the server counted %.0f accepted events but the client saw %d (was something else sending?)", v.ServerAccepted, clientAccepted)
	case v.ServerLost > 0:
		v.Problem = fmt.Sprintf("%.0f events were lost", v.ServerLost)
	case v.ServerSaved+v.ServerFailed < v.ServerAccepted:
		v.Problem = fmt.Sprintf("only %.0f of %.0f accepted events were saved within %s", v.ServerSaved+v.ServerFailed, v.ServerAccepted, o.verifyTimeout)
	}
	if o.databaseURL != "" && v.Problem == "" {
		rows, err := countRows(o.databaseURL)
		if err != nil {
			v.Problem = "counting rows: " + err.Error()
			return v
		}
		added := rows - rowsBefore
		v.RowsAdded = &added
		if float64(added) != v.ServerSaved {
			v.Problem = fmt.Sprintf("%d rows were added but the server saved %.0f events", added, v.ServerSaved)
		}
	}
	v.OK = v.Problem == ""
	return v
}

func printReport(r Report) {
	fmt.Printf("\nrequests   %d sent, %d measured, %d skipped (more than -max-in-flight were waiting)\n", r.Sent, r.Measured, r.Skipped)
	fmt.Printf("rate       %.1f requests/s, %.1f events accepted/s (target %.0f requests/s)\n", r.RequestsPerSec, r.AcceptedPerSec, r.TargetRate)

	codes := make([]string, 0, len(r.Statuses))
	for code := range r.Statuses {
		codes = append(codes, code)
	}
	slices.Sort(codes)
	var parts []string
	for _, code := range codes {
		parts = append(parts, fmt.Sprintf("%s × %d", code, r.Statuses[code]))
	}
	fmt.Printf("statuses   %s\n", strings.Join(parts, ", "))
	if len(r.LatencyMs) > 0 {
		fmt.Printf("latency    p50 %v ms, p90 %v ms, p95 %v ms, p99 %v ms, p99.9 %v ms, max %v ms (from when each request was due)\n",
			r.LatencyMs["p50"], r.LatencyMs["p90"], r.LatencyMs["p95"], r.LatencyMs["p99"], r.LatencyMs["p99.9"], r.LatencyMs["max"])
	}
	if s := r.Server; s != nil {
		if s.ProblemsReadingIt != "" {
			fmt.Printf("server     couldn't read stats: %s\n", s.ProblemsReadingIt)
		} else {
			fmt.Printf("server     %.1f events saved/s, %.1f accepted/s, %.0f rejected; %.1f events per flush, %.1f ms per flush\n",
				s.PersistedPerSec, s.AcceptedPerSec, s.RejectedEvents, s.EventsPerFlush, s.FlushMs)
			fmt.Printf("           end-to-end lag p50 %v s, p95 %v s, p99 %v s; CPU %.1f%%, peak memory %.1f MB, longest queue %.0f\n",
				s.LagSeconds["p50"], s.LagSeconds["p95"], s.LagSeconds["p99"], s.CPUPercent, s.PeakRSSMB, s.MaxQueueLength)
		}
	}
	if v := r.Verify; v != nil {
		fmt.Printf("verify     server accepted %.0f, saved %.0f, kept in failed-batch file %.0f, lost %.0f",
			v.ServerAccepted, v.ServerSaved, v.ServerFailed, v.ServerLost)
		if v.RowsAdded != nil {
			fmt.Printf(", rows added %d", *v.RowsAdded)
		}
		if v.OK {
			fmt.Println(": OK")
		} else {
			fmt.Println(": FAILED, " + v.Problem)
		}
	}
}
