package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestWriteTakesTheMedianPerLabel(t *testing.T) {
	var runs []run
	for _, js := range []string{
		`{"label":"A","latency_ms":{"p95":1,"p99":2},"server":{"persisted_events_per_second":100},"verify":{"ok":true}}`,
		`{"label":"A","latency_ms":{"p95":3,"p99":4},"server":{"persisted_events_per_second":3000},"verify":{"ok":true}}`,
		`{"label":"A","latency_ms":{"p95":2,"p99":3},"server":{"persisted_events_per_second":1200},"verify":{"ok":false}}`,
		`{"label":"B","latency_ms":{"p95":9,"p99":9}}`,
	} {
		var r run
		if err := json.Unmarshal([]byte(js), &r); err != nil {
			t.Fatal(err)
		}
		runs = append(runs, r)
	}
	var out strings.Builder
	if err := write(&out, runs); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("want a header, a separator and 2 rows, got:\n%s", out.String())
	}
	if want := "| A | 3 | 1,200 | "; !strings.HasPrefix(lines[2], want) {
		t.Errorf("row A = %q, want prefix %q", lines[2], want)
	}
	if !strings.Contains(lines[2], "| 2.0 | 3.0 |") || !strings.HasSuffix(lines[2], "| 2 of 3 |") {
		t.Errorf("row A = %q", lines[2])
	}
	// B has no server stats, so those columns show a dash.
	if !strings.Contains(lines[3], "| – |") || !strings.HasSuffix(lines[3], "| 0 of 1 |") {
		t.Errorf("row B = %q", lines[3])
	}
}

func TestFormat(t *testing.T) {
	cases := []struct {
		v      float64
		places int
		want   string
	}{{1234567, 0, "1,234,567"}, {999, 0, "999"}, {1234.5, 1, "1,234.5"}, {-1500, 0, "-1,500"}, {0.25, 2, "0.25"}}
	for _, c := range cases {
		if got := format(c.v, true, c.places); got != c.want {
			t.Errorf("format(%v) = %q, want %q", c.v, got, c.want)
		}
	}
}
