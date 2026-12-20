// Package metrics holds the Prometheus metrics the service exposes at
// GET /metrics. They answer three questions: how fast is it, where does it
// wait, and what does it lose.
//
// Never label a metric with a value clients choose, such as service_name: a
// buggy client could create unlimited time series.
package metrics

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds every metric below. It is the service's own, not the client
// library's global one, so nothing registers metrics here by accident.
var Registry = prometheus.NewRegistry()

var (
	HTTPRequests = counterVec("http_requests_total",
		"HTTP requests by route, method and status code.", "route", "method", "code")
	HTTPDuration = histogramVec("http_request_duration_seconds",
		"How long HTTP requests take, by route.", prometheus.DefBuckets, "route")

	LogsReceived = counterVec("logs_received_total",
		"Events that arrived, valid or not.", "endpoint")
	LogsAccepted = counter("logs_accepted_total",
		"Events that entered the queue.")
	LogsRejected = counterVec("logs_rejected_total",
		"Events refused, by reason.", "reason")
	LogsPersisted = counter("logs_persisted_total",
		"Events committed to storage.")

	BatchSize = histogram("batch_size",
		"Events per flushed batch.", []float64{1, 10, 50, 100, 250, 500, 1000})
	BatchFlushes = counterVec("batch_flush_total",
		"Batch flushes, by what triggered them: size, timer or shutdown.", "reason")
	BatchFlushDuration = histogram("batch_flush_duration_seconds",
		"Time spent saving a batch, including retries.", prometheus.DefBuckets)
	IngestToPersist = histogram("ingest_to_persist_seconds",
		"Time from accepting an event to committing it.", prometheus.ExponentialBuckets(0.01, 2, 12))

	StorageErrors = counterVec("storage_errors_total",
		"Failed storage writes, by class: transient, data or schema.", "class")
	StorageRetries = counter("storage_retries_total",
		"Storage writes retried after a wait.")
	FailedBatches = counter("failed_batches_total",
		"Batches that could not be saved to the database.")
	FailedEvents = counter("failed_events_total",
		"Events that could not be saved to the database.")
	LostEvents = counter("lost_events_total",
		"Failed events that could not be written to the failed-batch file either.")
	DeadLetterRows = counter("dead_letter_rows_total",
		"Events the database rejected, recorded in dead_letters.")
)

func init() {
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	// Show the reasons and classes at 0 before the first one happens, so
	// queries and dashboards see them from the start.
	LogsReceived.WithLabelValues("single")
	for _, r := range []string{"invalid_json", "too_large", "validation_failed", "queue_full", "shutting_down"} {
		LogsRejected.WithLabelValues(r)
	}
	for _, r := range []string{"size", "timer", "shutdown"} {
		BatchFlushes.WithLabelValues(r)
	}
	for _, c := range []string{"transient", "data", "schema"} {
		StorageErrors.WithLabelValues(c)
	}
}

// Handler serves the metrics in the Prometheus text format.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{Registry: Registry})
}

// RegisterQueue reports how full the queue is each time metrics are read.
func RegisterQueue(length func() int, capacity int) {
	Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "queue_length", Help: "Events waiting in the queue."},
			func() float64 { return float64(length()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "queue_capacity", Help: "The most events the queue can hold."},
			func() float64 { return float64(capacity) }),
	)
}

// RegisterPool reports the database connection pool each time metrics are read.
// stats returns the connections in use and the total time spent waiting for one.
func RegisterPool(stats func() (acquired int32, waited time.Duration)) {
	Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "db_pool_acquired_conns", Help: "Database connections in use."},
			func() float64 { n, _ := stats(); return float64(n) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "db_pool_acquire_wait_seconds_total", Help: "Total time spent waiting for a database connection."},
			func() float64 { _, d := stats(); return d.Seconds() }),
	)
}

// InstrumentHTTP counts and times every request. Routes are labelled by their
// pattern, such as /api/v1/logs/{id}, never by the raw path, which would make
// a new time series for every ID.
func InstrumentHTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		// The mux sets r.Pattern to the matched pattern, like "GET /api/v1/logs".
		route := "unmatched"
		if _, path, ok := strings.Cut(r.Pattern, " "); ok {
			route = path
		} else if r.Pattern != "" {
			route = r.Pattern
		}
		HTTPRequests.WithLabelValues(route, r.Method, strconv.Itoa(rec.status)).Inc()
		HTTPDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	Registry.MustRegister(c)
	return c
}

func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func histogram(name, help string, buckets []float64) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets})
	Registry.MustRegister(h)
	return h
}

func histogramVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}
