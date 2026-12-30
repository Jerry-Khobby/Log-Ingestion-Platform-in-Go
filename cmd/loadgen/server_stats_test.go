package main

import (
	"math"
	"strings"
	"testing"
)

const sampleMetrics = `# HELP logs_persisted_total Events committed to storage.
# TYPE logs_persisted_total counter
logs_persisted_total 1000
logs_rejected_total{reason="queue_full"} 5
logs_rejected_total{reason="invalid"} 2
odd_label{msg="has a space"} 3
ingest_to_persist_seconds_bucket{le="1"} 10
ingest_to_persist_seconds_bucket{le="2"} 30
ingest_to_persist_seconds_bucket{le="+Inf"} 40
`

func TestParseMetrics(t *testing.T) {
	m, err := parseMetrics(strings.NewReader(sampleMetrics))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]float64{
		"logs_persisted_total":                        1000,
		`logs_rejected_total{reason="queue_full"}`:    5,
		`odd_label{msg="has a space"}`:                3,
		`ingest_to_persist_seconds_bucket{le="+Inf"}`: 40,
	} {
		if m[name] != want {
			t.Errorf("%s = %v, want %v", name, m[name], want)
		}
	}
	if got := sumPrefix(m, "logs_rejected_total"); got != 7 {
		t.Errorf("sumPrefix = %v, want 7", got)
	}
}

func TestQuantile(t *testing.T) {
	// 10 events up to 1 s, 20 between 1 and 2 s, 10 above 2 s.
	b := []bucket{{1, 10}, {2, 30}, {math.Inf(1), 40}}
	cases := map[float64]float64{
		0.25: 1,   // the 10th event: top of the first bucket
		0.5:  1.5, // the 20th: halfway through the second bucket
		0.95: 2,   // in +Inf: the largest finite bound
	}
	for q, want := range cases {
		if got := quantile(b, q); math.Abs(got-want) > 1e-9 {
			t.Errorf("quantile(%v) = %v, want %v", q, got, want)
		}
	}
}

func TestComputeStatsUsesOnlyTheWindow(t *testing.T) {
	a := metrics{
		"logs_persisted_total": 1000, "process_cpu_seconds_total": 10,
		"batch_size_sum": 5000, "batch_size_count": 10,
		`ingest_to_persist_seconds_bucket{le="1"}`:    100,
		`ingest_to_persist_seconds_bucket{le="+Inf"}`: 100,
	}
	b := metrics{
		"logs_persisted_total": 3000, "process_cpu_seconds_total": 15,
		"batch_size_sum": 7000, "batch_size_count": 20,
		`ingest_to_persist_seconds_bucket{le="1"}`:    100,
		`ingest_to_persist_seconds_bucket{le="+Inf"}`: 200,
	}
	s := computeStats(a, b, 10, 50e6, 7)
	if s.PersistedPerSec != 200 || s.CPUPercent != 50 || s.EventsPerFlush != 200 || s.PeakRSSMB != 50 {
		t.Errorf("got %+v", s)
	}
	// Every event in the window took more than 1 s, so p50 is reported as
	// at least the largest finite bound.
	if s.LagSeconds["p50"] != 1 {
		t.Errorf("lag p50 = %v, want 1", s.LagSeconds["p50"])
	}
}
