package health

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func check(t *testing.T, r *Readiness, status int, body string) {
	t.Helper()
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if got := strings.TrimSpace(rec.Body.String()); rec.Code != status || got != body {
		t.Errorf("got %d %s\nwant %d %s", rec.Code, got, status, body)
	}
}

func queueAt(f float64) func() float64 { return func() float64 { return f } }

func TestReady(t *testing.T) {
	up := func(context.Context) error { return nil }
	check(t, NewReadiness(up, queueAt(0.1234)), 200,
		`{"status":"ready","checks":{"database":"ok","shutting_down":false,"queue_utilisation":0.12}}`)
}

func TestReadyWithoutDatabase(t *testing.T) {
	check(t, NewReadiness(nil, queueAt(0)), 200,
		`{"status":"ready","checks":{"shutting_down":false,"queue_utilisation":0}}`)
}

func TestReadyFailsWhenDatabaseIsDown(t *testing.T) {
	down := func(context.Context) error { return errors.New("connection refused") }
	check(t, NewReadiness(down, queueAt(0)), 503,
		`{"status":"not_ready","checks":{"database":"unreachable","shutting_down":false,"queue_utilisation":0}}`)
}

func TestReadyFailsDuringShutdown(t *testing.T) {
	up := func(context.Context) error { return nil }
	r := NewReadiness(up, queueAt(0))
	r.SetShuttingDown()
	check(t, r, 503,
		`{"status":"not_ready","checks":{"database":"ok","shutting_down":true,"queue_utilisation":0}}`)
}

func TestReadyCachesPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pings := 0
		var err error
		r := NewReadiness(func(context.Context) error { pings++; return err }, queueAt(0))

		const ready = `{"status":"ready","checks":{"database":"ok","shutting_down":false,"queue_utilisation":0}}`
		check(t, r, 200, ready)
		err = errors.New("down")
		time.Sleep(time.Second)
		check(t, r, 200, ready) // still the cached result
		if pings != 1 {
			t.Errorf("pings = %d, want 1", pings)
		}

		time.Sleep(time.Second)
		check(t, r, 503, `{"status":"not_ready","checks":{"database":"unreachable","shutting_down":false,"queue_utilisation":0}}`)
		err = nil
		time.Sleep(2 * time.Second)
		check(t, r, 200, ready) // recovers by itself
	})
}

func TestReadyGivesUpOnSlowDatabase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hangs := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		start := time.Now()
		check(t, NewReadiness(hangs, queueAt(0)), 503,
			`{"status":"not_ready","checks":{"database":"unreachable","shutting_down":false,"queue_utilisation":0}}`)
		if took := time.Since(start); took != time.Second {
			t.Errorf("took %v, want 1s", took)
		}
	})
}
