package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestInstrumentHTTPLabelsByRoute(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/logs/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	h := InstrumentHTTP(mux)

	count := func(route, method, code string) float64 {
		return testutil.ToFloat64(HTTPRequests.WithLabelValues(route, method, code))
	}
	before404 := count("/api/v1/logs/{id}", "GET", "404")
	beforeUnmatched := count("unmatched", "GET", "404")

	for _, path := range []string{"/api/v1/logs/a", "/api/v1/logs/b", "/nowhere"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	if got := count("/api/v1/logs/{id}", "GET", "404") - before404; got != 2 {
		t.Errorf("route requests = %v, want 2 (both IDs share one series)", got)
	}
	if got := count("unmatched", "GET", "404") - beforeUnmatched; got != 1 {
		t.Errorf("unmatched requests = %v, want 1", got)
	}
}

// The registry is shared, so register the queue only once even when tests repeat.
var registerQueue sync.Once

func TestMetricsFollowPrometheusConventions(t *testing.T) {
	registerQueue.Do(func() { RegisterQueue(func() int { return 3 }, 10) })
	problems, err := testutil.GatherAndLint(Registry)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Errorf("%s: %s", p.Metric, p.Text)
	}

	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	for _, want := range []string{
		"queue_length 3", "queue_capacity 10",
		`logs_rejected_total{reason="queue_full"} 0`,
		`batch_flush_total{reason="timer"} 0`,
		"go_goroutines",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics output has no %q", want)
		}
	}
}
