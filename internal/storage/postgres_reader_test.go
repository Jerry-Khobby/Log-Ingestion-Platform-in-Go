package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

func TestPostgresGetLog(t *testing.T) {
	w, _ := newTestWriter(t, StrategyCopy)
	ctx := context.Background()
	want := testEvent(t, "Payment processing failed")
	if err := w.WriteBatch(ctx, []logs.LogEvent{want}); err != nil {
		t.Fatal(err)
	}

	got, err := w.Reader().GetLog(ctx, want.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}

	_, err = w.Reader().GetLog(ctx, testEvent(t, "never stored").ID)
	if !errors.Is(err, logs.ErrNotFound) {
		t.Errorf("unknown id: err = %v, want ErrNotFound", err)
	}
}

func TestPostgresListLogs(t *testing.T) {
	w, _ := newTestWriter(t, StrategyCopy)
	ctx := context.Background()
	day := func(d int) time.Time { return time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC) }

	add := func(msg, service string, sev logs.Severity, at time.Time) logs.LogEvent {
		e := testEvent(t, msg)
		e.ServiceName, e.Severity, e.EventTimestamp = service, sev, at
		return e
	}
	// d1 and d2 share a timestamp; IDs are generated in order, so d2 sorts first.
	if err := w.WriteBatch(ctx, []logs.LogEvent{
		add("a", "auth", logs.SeverityInfo, day(1)),
		add("b", "payment", logs.SeverityError, day(2)),
		add("c", "payment", logs.SeverityInfo, day(3)),
		add("d1", "payment", logs.SeverityError, day(4)),
		add("d2", "auth", logs.SeverityError, day(4)),
	}); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		filter logs.Filter
		want   []string
		total  int64
	}{
		{"everything, newest first", logs.Filter{Page: 1, Limit: 50}, []string{"d2", "d1", "c", "b", "a"}, 5},
		{"service", logs.Filter{ServiceName: "payment", Page: 1, Limit: 50}, []string{"d1", "c", "b"}, 3},
		{"severity", logs.Filter{Severity: logs.SeverityError, Page: 1, Limit: 50}, []string{"d2", "d1", "b"}, 3},
		{"start included, end excluded", logs.Filter{StartTime: day(2), EndTime: day(4), Page: 1, Limit: 50}, []string{"c", "b"}, 2},
		{"all filters", logs.Filter{ServiceName: "payment", Severity: logs.SeverityError, StartTime: day(1), EndTime: day(3), Page: 1, Limit: 50}, []string{"b"}, 1},
		{"page 1", logs.Filter{Page: 1, Limit: 2}, []string{"d2", "d1"}, 5},
		{"page 3", logs.Filter{Page: 3, Limit: 2}, []string{"a"}, 5},
		{"past the end", logs.Filter{Page: 9, Limit: 2}, nil, 5},
		{"injection attempt", logs.Filter{ServiceName: "x' OR '1'='1", Page: 1, Limit: 50}, nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events, total, err := w.Reader().ListLogs(ctx, tt.filter)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, e := range events {
				got = append(got, e.Message)
			}
			if !reflect.DeepEqual(got, tt.want) || total != tt.total {
				t.Errorf("got %v (total %d), want %v (total %d)", got, total, tt.want, tt.total)
			}
		})
	}
}
