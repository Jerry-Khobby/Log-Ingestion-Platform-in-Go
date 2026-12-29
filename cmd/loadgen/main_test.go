package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/fakelogs"
	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

// Bodies must pass the server's own decoding and validation.
func TestBodiesAreValidRequests(t *testing.T) {
	gen := fakelogs.New(3)
	decode := func(raw []byte) logs.LogEvent {
		t.Helper()
		var e logs.LogEvent
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&e); err != nil {
			t.Fatalf("decoding %s: %v", raw, err)
		}
		e.Normalize()
		if err := e.Validate(logs.DefaultLimits()); err != nil {
			t.Fatalf("invalid event %s: %v", raw, err)
		}
		return e
	}

	single := makeBody(gen, 0, time.Now())
	if bytes.Contains(single, []byte(`"id"`)) || bytes.Contains(single, []byte(`ingested_at`)) {
		t.Errorf("body sends server-owned fields: %s", single)
	}
	decode(single)

	var bulk struct{ Events []json.RawMessage }
	if err := json.Unmarshal(makeBody(gen, 25, time.Now()), &bulk); err != nil {
		t.Fatal(err)
	}
	if len(bulk.Events) != 25 {
		t.Fatalf("bulk body has %d events, want 25", len(bulk.Events))
	}
	for _, raw := range bulk.Events {
		decode(raw)
	}
}

func TestPercentile(t *testing.T) {
	values := make([]float64, 100)
	for i := range values {
		values[i] = float64(i + 1) // 1..100
	}
	for p, want := range map[float64]float64{50: 50, 95: 95, 99: 99, 100: 100, 0.1: 1} {
		if got := percentile(values, p); got != want {
			t.Errorf("p%v = %v, want %v", p, got, want)
		}
	}
}

// The schedule sends rate × duration requests, whatever the server does.
func TestSendKeepsTheSchedule(t *testing.T) {
	var received atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	o := options{rate: 200, duration: time.Second, warmup: 200 * time.Millisecond, maxInFlight: 100, timeout: time.Second, seed: 1}
	results, skipped := send(o, srv.Client(), srv.URL+"/api/v1/logs")
	rep := summarise(o, srv.URL, results, skipped)

	if rep.Sent != 200 || received.Load() != 200 || skipped != 0 {
		t.Fatalf("sent %d, server got %d, skipped %d; want 200, 200, 0", rep.Sent, received.Load(), skipped)
	}
	if rep.Measured != 160 || rep.Statuses["202"] != 160 || rep.AcceptedEvents != 200 {
		t.Errorf("measured %d, statuses %v, accepted %d; want 160 after the warm-up, all 202, 200 accepted",
			rep.Measured, rep.Statuses, rep.AcceptedEvents)
	}
}

// A slow server must not slow the sender down: requests over the in-flight
// limit are skipped and counted, and latency includes the server's delay.
func TestSendStaysOpenWhenTheServerIsSlow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	o := options{rate: 100, duration: 500 * time.Millisecond, maxInFlight: 10, timeout: 2 * time.Second, seed: 1}
	start := time.Now()
	results, skipped := send(o, srv.Client(), srv.URL+"/api/v1/logs")
	rep := summarise(o, srv.URL, results, skipped)

	if rep.Sent+skipped != 50 || skipped == 0 {
		t.Fatalf("sent %d and skipped %d, want 50 due in total with some skipped", rep.Sent, skipped)
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Errorf("took %s; the sender waited for the server", elapsed)
	}
	if p50 := rep.LatencyMs["p50"].(float64); p50 < 300 {
		t.Errorf("p50 = %v ms, want at least the server's 300 ms", p50)
	}
}

func TestVerifyCatchesMissingEvents(t *testing.T) {
	var saved atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "logs_accepted_total 10\nlogs_persisted_total %d\nfailed_events_total 0\nlost_events_total 0\n", saved.Load())
	}))
	defer srv.Close()
	o := options{url: srv.URL, verifyTimeout: 600 * time.Millisecond}
	before := counters{}

	saved.Store(10)
	if v := verify(o, srv.Client(), before, 0, 10); !v.OK {
		t.Errorf("all saved: got %+v, want OK", v)
	}
	saved.Store(7)
	if v := verify(o, srv.Client(), before, 0, 10); v.OK {
		t.Error("3 of 10 events missing, but verification passed")
	}
	saved.Store(10)
	if v := verify(o, srv.Client(), before, 0, 12); v.OK {
		t.Error("client and server disagree on accepted events, but verification passed")
	}
}
