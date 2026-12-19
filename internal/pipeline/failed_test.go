package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/Jerry-Khobby/Log-Ingestion-Platform-in-Go/internal/logs"
)

func counts(f *FailedBatches) ([]int, int) {
	recent, total := f.Recent()
	var got []int
	for _, b := range recent {
		got = append(got, b.EventCount)
	}
	return got, total
}

func TestFailedBatchesKeepsNewest(t *testing.T) {
	f := NewFailedBatches(3)
	for i, want := range [][]int{{1}, {2, 1}, {3, 2, 1}, {4, 3, 2}, {5, 4, 3}, {6, 5, 4}, {7, 6, 5}} {
		f.add(FailedBatch{EventCount: i + 1})
		if got, total := counts(f); !equal(got, want) || total != i+1 {
			t.Errorf("after %d: got %v (total %d), want %v", i+1, got, total, want)
		}
	}
}

func TestFailedBatchesConcurrentUse(t *testing.T) {
	f := NewFailedBatches(10)
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { f.add(FailedBatch{EventCount: 1}); f.Recent() })
	}
	wg.Wait()
	if got, total := counts(f); len(got) != 10 || total != 50 {
		t.Errorf("kept %d of %d, want 10 of 50", len(got), total)
	}
}

func getFailed(f *FailedBatches) string {
	rec := httptest.NewRecorder()
	f.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/failed-batches", nil))
	return strings.TrimSpace(rec.Body.String())
}

func TestFailedBatchesEmptyResponse(t *testing.T) {
	if got := getFailed(NewFailedBatches(3)); got != `{"data":[],"total":0}` {
		t.Errorf("body = %s", got)
	}
}

func TestWorkerReportsFailedBatch(t *testing.T) {
	tests := []struct {
		name    string
		fileErr error
		want    string
	}{
		{"kept in file", nil, `"event_count":3,"error":"storage is unavailable","in_file":true}],"total":1}`},
		{"lost", errors.New("disk full"), `"event_count":3,"error":"storage is unavailable","in_file":false}],"total":1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				down := &scriptedWriter{decide: func(int, []logs.LogEvent) error {
					return errors.New("failed to connect to user=secret: 10.0.0.5")
				}}
				file := &scriptedWriter{decide: func(int, []logs.LogEvent) error { return tt.fileErr }}
				history := NewFailedBatches(5)
				runBatch(t.Context(), t, 3, Sinks{Writer: down, Failed: file, History: history})

				got := getFailed(history)
				if !strings.HasSuffix(got, tt.want) {
					t.Errorf("body = %s, want it to end with %s", got, tt.want)
				}
				if strings.Contains(got, "secret") {
					t.Error("response leaks connection details")
				}
			})
		})
	}
}

func TestPublicReason(t *testing.T) {
	tests := map[string]error{
		" (SQLSTATE 42P01)":                   errSchema,
		"the write timed out":                 fmt.Errorf("committing: %w", context.DeadlineExceeded),
		"the write was cancelled by shutdown": context.Canceled,
		"storage is unavailable":              errNetwork,
	}
	for want, err := range tests {
		if got := publicReason(err); got != want {
			t.Errorf("publicReason(%v) = %q, want %q", err, got, want)
		}
	}
}
