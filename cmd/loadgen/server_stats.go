package main

import (
	"log"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ServerStats is what the server's /metrics showed over the measured part of
// the run (after the warm-up). Throughput here is what was saved, which can
// be lower than what was sent when the server is overloaded.
type ServerStats struct {
	WindowSeconds     float64            `json:"window_seconds"`
	PersistedPerSec   float64            `json:"persisted_events_per_second"`
	AcceptedPerSec    float64            `json:"accepted_events_per_second"`
	RejectedEvents    float64            `json:"rejected_events"`
	LagSeconds        map[string]float64 `json:"end_to_end_lag_seconds,omitempty"`
	EventsPerFlush    float64            `json:"events_per_flush"`
	FlushMs           float64            `json:"mean_flush_ms"`
	PoolWaitSeconds   float64            `json:"db_pool_wait_seconds"`
	CPUPercent        float64            `json:"cpu_percent"`
	PeakRSSMB         float64            `json:"peak_rss_mb"`
	MaxQueueLength    float64            `json:"max_queue_length"`
	ProblemsReadingIt string             `json:"problem,omitempty"`
}

// watcher snapshots /metrics when the warm-up ends and when sending stops,
// and samples memory and queue length every second in between.
type watcher struct {
	client  *http.Client
	base    string
	done    chan struct{}
	wg      sync.WaitGroup
	mu      sync.Mutex
	start   metrics
	startAt time.Time
	peakRSS float64
	maxQ    float64
	problem string
}

func startWatching(client *http.Client, base string, warmup time.Duration) *watcher {
	w := &watcher{client: client, base: base, done: make(chan struct{})}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case <-time.After(warmup):
		case <-w.done:
			return
		}
		m, err := readMetrics(client, base)
		w.mu.Lock()
		w.start, w.startAt = m, time.Now()
		if err != nil {
			w.problem = "reading /metrics after the warm-up: " + err.Error()
		}
		w.mu.Unlock()

		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-w.done:
				return
			case <-tick.C:
				if m, err := readMetrics(client, base); err == nil {
					w.note(m)
				}
			}
		}
	}()
	return w
}

func (w *watcher) note(m metrics) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.peakRSS = max(w.peakRSS, m["process_resident_memory_bytes"])
	w.maxQ = max(w.maxQ, m["queue_length"])
}

// stop ends the watch and works out the stats for the measured part.
func (w *watcher) stop() *ServerStats {
	close(w.done)
	w.wg.Wait()
	end, err := readMetrics(w.client, w.base)
	endAt := time.Now()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.problem != "" || w.start == nil {
		return &ServerStats{ProblemsReadingIt: w.problem}
	}
	if err != nil {
		return &ServerStats{ProblemsReadingIt: "reading /metrics at the end: " + err.Error()}
	}
	w.peakRSS = max(w.peakRSS, end["process_resident_memory_bytes"])
	w.maxQ = max(w.maxQ, end["queue_length"])
	return computeStats(w.start, end, endAt.Sub(w.startAt).Seconds(), w.peakRSS, w.maxQ)
}

func computeStats(a, b metrics, window, peakRSS, maxQ float64) *ServerStats {
	d := func(name string) float64 { return b[name] - a[name] }
	s := &ServerStats{
		WindowSeconds:   round(window, 1),
		PersistedPerSec: round(d("logs_persisted_total")/window, 1),
		AcceptedPerSec:  round(d("logs_accepted_total")/window, 1),
		RejectedEvents:  sumPrefix(b, "logs_rejected_total") - sumPrefix(a, "logs_rejected_total"),
		PoolWaitSeconds: round(d("db_pool_acquire_wait_seconds_total"), 3),
		CPUPercent:      round(d("process_cpu_seconds_total")/window*100, 1),
		PeakRSSMB:       round(peakRSS/1e6, 1),
		MaxQueueLength:  maxQ,
	}
	if n := d("batch_size_count"); n > 0 {
		s.EventsPerFlush = round(d("batch_size_sum")/n, 1)
	}
	if n := d("batch_flush_duration_seconds_count"); n > 0 {
		s.FlushMs = round(d("batch_flush_duration_seconds_sum")/n*1000, 1)
	}
	if buckets := histogramDelta(a, b, "ingest_to_persist_seconds"); len(buckets) > 0 {
		s.LagSeconds = map[string]float64{}
		for _, p := range []float64{50, 95, 99} {
			s.LagSeconds["p"+strconv.Itoa(int(p))] = round(quantile(buckets, p/100), 3)
		}
	}
	return s
}

func sumPrefix(m metrics, name string) float64 {
	var total float64
	for k, v := range m {
		if k == name || strings.HasPrefix(k, name+"{") {
			total += v
		}
	}
	return total
}

type bucket struct{ le, count float64 }

// histogramDelta returns the cumulative bucket counts observed between a and
// b, sorted by upper bound, with +Inf last.
func histogramDelta(a, b metrics, name string) []bucket {
	prefix := name + `_bucket{le="`
	var out []bucket
	for k, v := range b {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		le, err := strconv.ParseFloat(strings.TrimSuffix(k[len(prefix):], `"}`), 64)
		if err != nil {
			log.Printf("skipping bucket %s: %v", k, err)
			continue
		}
		out = append(out, bucket{le: le, count: v - a[k]})
	}
	slices.SortFunc(out, func(x, y bucket) int {
		switch {
		case x.le < y.le:
			return -1
		case x.le > y.le:
			return 1
		}
		return 0
	})
	if len(out) == 0 || out[len(out)-1].count == 0 {
		return nil
	}
	return out
}

// quantile estimates the q-quantile from cumulative buckets by linear
// interpolation inside the bucket it falls in, as Prometheus's
// histogram_quantile does. If it falls in the +Inf bucket, it returns the
// largest finite bound: the true value is at least that.
func quantile(buckets []bucket, q float64) float64 {
	total := buckets[len(buckets)-1].count
	rank := q * total
	lower, below := 0.0, 0.0
	for _, b := range buckets {
		if b.count >= rank {
			if math.IsInf(b.le, 1) {
				return lower
			}
			if b.count == below {
				return b.le
			}
			return lower + (b.le-lower)*(rank-below)/(b.count-below)
		}
		lower, below = b.le, b.count
	}
	return lower
}
