// Package health answers whether the service is running and whether it should
// be sent traffic.
package health

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pingTimeout = time.Second
	pingMaxAge  = 2 * time.Second // reuse a result this long, so probes don't load the database
)

// Readiness serves GET /ready.
type Readiness struct {
	ping         func(context.Context) error // nil when there is no database
	utilisation  func() float64
	shuttingDown atomic.Bool

	mu       sync.Mutex // also makes simultaneous probes share one ping
	pingedAt time.Time
	pingErr  error
}

// NewReadiness builds a Readiness. ping checks the database and may be nil;
// utilisation says how full the queue is, from 0 to 1.
func NewReadiness(ping func(context.Context) error, utilisation func() float64) *Readiness {
	return &Readiness{ping: ping, utilisation: utilisation}
}

// SetShuttingDown makes every later check report not ready.
func (r *Readiness) SetShuttingDown() { r.shuttingDown.Store(true) }

type response struct {
	Status string `json:"status"`
	Checks checks `json:"checks"`
}

type checks struct {
	Database         string  `json:"database,omitempty"`
	ShuttingDown     bool    `json:"shutting_down"`
	QueueUtilisation float64 `json:"queue_utilisation"`
}

// ServeHTTP answers 200 if the service can take traffic, and 503 if not.
func (r *Readiness) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	body := response{Status: "ready", Checks: checks{
		ShuttingDown:     r.shuttingDown.Load(),
		QueueUtilisation: math.Round(r.utilisation()*100) / 100,
	}}
	ready := !body.Checks.ShuttingDown

	if r.ping != nil {
		body.Checks.Database = "ok"
		if r.checkDatabase() != nil {
			body.Checks.Database = "unreachable"
			ready = false
		}
	}

	status := http.StatusOK
	if !ready {
		body.Status = "not_ready"
		status = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("writing readiness response failed", "error", err)
	}
}

// checkDatabase pings the database, or returns the last result if it is recent.
func (r *Readiness) checkDatabase() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.pingedAt.IsZero() && time.Since(r.pingedAt) < pingMaxAge {
		return r.pingErr
	}

	// Not the request's context: a probe that hangs up early must not leave a
	// false failure behind for the next one.
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	err := r.ping(ctx)
	if err != nil && r.pingErr == nil {
		slog.Warn("database is unreachable", "error", err)
	}
	r.pingErr = err
	r.pingedAt = time.Now()
	return err
}
