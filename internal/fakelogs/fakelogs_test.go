package fakelogs

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

func TestEventsFollowThePayloadRules(t *testing.T) {
	g := New(1)
	at := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	const n = 20000
	severities := map[logs.Severity]int{}
	services := map[string]bool{}

	for range n {
		e := g.Event(at)
		e.Normalize()
		if err := e.Validate(logs.DefaultLimits()); err != nil {
			t.Fatalf("invalid event %+v: %v", e, err)
		}
		if l := len(e.Message); l < 80 || l > 300 {
			t.Fatalf("message is %d bytes, want 80–300", l)
		}
		if len(e.Metadata) > 5 {
			t.Fatalf("metadata has %d keys, want at most 5", len(e.Metadata))
		}
		if _, err := json.Marshal(e); err != nil {
			t.Fatal(err)
		}
		severities[e.Severity]++
		services[e.ServiceName] = true
	}

	if len(services) != 20 {
		t.Errorf("saw %d services, want 20", len(services))
	}
	for _, s := range SeverityMix {
		got := float64(severities[s.Severity]) / n * 100
		if diff := got - float64(s.Percent); diff < -1.5 || diff > 1.5 {
			t.Errorf("%s is %.1f%% of events, want about %d%%", s.Severity, got, s.Percent)
		}
	}
}

func TestSameSeedSameEvents(t *testing.T) {
	at := time.Now()
	a, b := New(7).Event(at), New(7).Event(at)
	if a.Message != b.Message || a.ServiceName != b.ServiceName {
		t.Error("the same seed gave different events")
	}
}
