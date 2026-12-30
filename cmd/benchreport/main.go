// Command benchreport reads the JSON files written by loadgen -json and prints
// a Markdown table with one row per label: the median of every run with that
// label, as the build plan's results template asks.
//
//	go run ./cmd/benchreport results/e1/*.json
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
)

// run holds the fields of a loadgen report that the table needs.
type run struct {
	Label     string             `json:"label"`
	LatencyMs map[string]float64 `json:"latency_ms"`
	Server    *struct {
		PersistedPerSec float64            `json:"persisted_events_per_second"`
		RejectedEvents  float64            `json:"rejected_events"`
		LagSeconds      map[string]float64 `json:"end_to_end_lag_seconds"`
		EventsPerFlush  float64            `json:"events_per_flush"`
		FlushMs         float64            `json:"mean_flush_ms"`
		CPUPercent      float64            `json:"cpu_percent"`
		PeakRSSMB       float64            `json:"peak_rss_mb"`
	} `json:"server"`
	Verify *struct {
		OK bool `json:"ok"`
	} `json:"verify"`
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: benchreport FILE.json...")
	}
	var runs []run
	for _, path := range os.Args[1:] {
		data, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		var r run
		if err := json.Unmarshal(data, &r); err != nil {
			log.Fatalf("%s: %v", path, err)
		}
		if r.Label == "" {
			r.Label = path
		}
		runs = append(runs, r)
	}
	if err := write(os.Stdout, runs); err != nil {
		log.Fatal(err)
	}
}

// column is one table column: a heading and how to read its value from a run.
// ok is false when the run doesn't have the value.
type column struct {
	heading string
	places  int
	value   func(run) (float64, bool)
}

var columns = []column{
	{"Persisted events/s", 0, func(r run) (float64, bool) { return server(r, "persisted") }},
	{"Rejected events", 0, func(r run) (float64, bool) { return server(r, "rejected") }},
	{"p95 ingest (ms)", 1, func(r run) (float64, bool) { v, ok := r.LatencyMs["p95"]; return v, ok }},
	{"p99 ingest (ms)", 1, func(r run) (float64, bool) { v, ok := r.LatencyMs["p99"]; return v, ok }},
	{"p95 end-to-end lag (s)", 2, func(r run) (float64, bool) { return server(r, "lag95") }},
	{"Events per flush", 0, func(r run) (float64, bool) { return server(r, "flush_events") }},
	{"Flush (ms)", 0, func(r run) (float64, bool) { return server(r, "flush_ms") }},
	{"CPU (%)", 0, func(r run) (float64, bool) { return server(r, "cpu") }},
	{"RSS (MB)", 0, func(r run) (float64, bool) { return server(r, "rss") }},
}

func server(r run, field string) (float64, bool) {
	s := r.Server
	if s == nil {
		return 0, false
	}
	switch field {
	case "persisted":
		return s.PersistedPerSec, true
	case "rejected":
		return s.RejectedEvents, true
	case "lag95":
		v, ok := s.LagSeconds["p95"]
		return v, ok
	case "flush_events":
		return s.EventsPerFlush, true
	case "flush_ms":
		return s.FlushMs, true
	case "cpu":
		return s.CPUPercent, true
	case "rss":
		return s.PeakRSSMB, true
	}
	return 0, false
}

func write(w io.Writer, runs []run) error {
	var labels []string
	byLabel := map[string][]run{}
	for _, r := range runs {
		if _, seen := byLabel[r.Label]; !seen {
			labels = append(labels, r.Label)
		}
		byLabel[r.Label] = append(byLabel[r.Label], r)
	}

	head := []string{"Config", "Runs"}
	for _, c := range columns {
		head = append(head, c.heading)
	}
	head = append(head, "Verified")
	if _, err := fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(head, " | "), strings.Repeat(" --- |", len(head))); err != nil {
		return err
	}

	for _, label := range labels {
		group := byLabel[label]
		row := []string{label, strconv.Itoa(len(group))}
		for _, c := range columns {
			var vals []float64
			for _, r := range group {
				if v, ok := c.value(r); ok {
					vals = append(vals, v)
				}
			}
			row = append(row, format(median(vals), len(vals) > 0, c.places))
		}
		row = append(row, verified(group))
		if _, err := fmt.Fprintf(w, "| %s |\n", strings.Join(row, " | ")); err != nil {
			return err
		}
	}
	return nil
}

func median(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	s := slices.Clone(vals)
	slices.Sort(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func format(v float64, ok bool, places int) string {
	if !ok {
		return "–"
	}
	s := strconv.FormatFloat(v, 'f', places, 64)
	// Thousands separators make the large throughput numbers readable.
	intPart, frac, hasFrac := strings.Cut(s, ".")
	neg := strings.HasPrefix(intPart, "-")
	intPart = strings.TrimPrefix(intPart, "-")
	var b strings.Builder
	for i, d := range intPart {
		if i > 0 && (len(intPart)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(d)
	}
	out := b.String()
	if neg {
		out = "-" + out
	}
	if hasFrac {
		out += "." + frac
	}
	return out
}

func verified(group []run) string {
	ok := 0
	for _, r := range group {
		if r.Verify != nil && r.Verify.OK {
			ok++
		}
	}
	if ok == len(group) {
		return "yes"
	}
	return fmt.Sprintf("%d of %d", ok, len(group))
}
