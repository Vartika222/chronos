package chronos

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type scenario struct {
	Name    string
	Handler struct {
		Stop         bool
		UntilLost    bool `json:"until_lost"`
		SleepMS      int  `json:"sleep_ms"`
		Return       any
		ReturnBytes  int `json:"return_bytes"`
		Unsendable   bool
		Crash        string
		Error        *string
		NonRetryable bool `json:"non_retryable"`
		RetryAfterMS int  `json:"retry_after_ms"`
	}
	Complete []struct {
		Status  int
		DelayMS int `json:"delay_ms"`
	}
	Heartbeat       int
	HeartbeatMS     int `json:"heartbeat_ms"`
	DrainMS         int `json:"drain_ms"`
	Reports         []expectedReport
	DuringReport    int32 `json:"heartbeats_during_report"`
	ReturnsWithinMS int   `json:"returns_within_ms"`
}

type expectedReport struct {
	Failed        bool
	Output        any
	ErrorContains string  `json:"error_contains"`
	NonRetryable  bool    `json:"non_retryable"`
	RetryAfterMS  float64 `json:"retry_after_ms"`
}

// The scenarios every SDK's worker must pass: sdk/protocol/scenarios.json.
func TestWorkerProtocol(t *testing.T) {
	b, err := os.ReadFile("../../protocol/scenarios.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct{ Scenarios []scenario }
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Scenarios) == 0 {
		t.Fatal("no scenarios")
	}
	for _, s := range file.Scenarios {
		t.Run(s.Name, func(t *testing.T) { t.Parallel(); play(t, s) })
	}
}

func play(t *testing.T, s scenario) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var mu sync.Mutex
	var reports []map[string]any
	var polls, reporting, during atomic.Int32
	handled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/poll"):
			if polls.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"id": 1, "fencing_token": 1, "execution_id": "x", "step_id": "a", "activity": "a", "attempt": 1}`))
				return
			}
			time.Sleep(20 * time.Millisecond)
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			during.Add(reporting.Load())
			w.WriteHeader(max(s.Heartbeat, 200))
		case strings.HasSuffix(r.URL.Path, "/complete"):
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			mu.Lock()
			reports = append(reports, m)
			n := len(reports)
			mu.Unlock()
			if n <= len(s.Complete) {
				reporting.Store(1)
				time.Sleep(time.Duration(s.Complete[n-1].DelayMS) * time.Millisecond)
				reporting.Store(0)
				w.WriteHeader(s.Complete[n-1].Status)
			}
		}
	}))
	defer srv.Close()

	h := s.Handler
	w := &Worker{Client: &Client{URL: srv.URL, HTTP: &http.Client{}}, ID: "w", Queues: []string{"q"}, Log: slog.New(slog.DiscardHandler),
		Heartbeat: time.Duration(s.HeartbeatMS) * time.Millisecond, Drain: time.Duration(s.DrainMS) * time.Millisecond,
		Handlers: map[string]Handler{"a": func(ctx context.Context, _ *Task) (any, error) {
			defer close(handled)
			if h.Stop {
				stop()
			}
			if h.UntilLost {
				<-ctx.Done()
			}
			sleep(ctx, time.Duration(h.SleepMS)*time.Millisecond)
			switch {
			case h.ReturnBytes > 0:
				return strings.Repeat("x", h.ReturnBytes), nil
			case h.Unsendable:
				return func() {}, nil
			case h.Crash != "":
				panic(h.Crash)
			case h.Error != nil:
				err := errors.New(*h.Error)
				if h.NonRetryable {
					err = NonRetryable(err)
				}
				if h.RetryAfterMS > 0 {
					err = RetryAfter(err, time.Duration(h.RetryAfterMS)*time.Millisecond)
				}
				return nil, err
			}
			return h.Return, nil
		}}}
	began := time.Now()
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	if !h.Stop {
		go func() {
			<-handled
			for {
				mu.Lock()
				n := len(reports)
				mu.Unlock()
				if n >= len(s.Reports) && polls.Load() > 1 {
					stop()
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("still running after 10s: %d polls, reports %.200v", polls.Load(), reports)
	}
	if s.ReturnsWithinMS > 0 {
		if took := time.Since(began); took > time.Duration(s.ReturnsWithinMS)*time.Millisecond {
			t.Errorf("returned after %v, want within %d ms", took, s.ReturnsWithinMS)
		}
		return // what becomes of the unfinished task is up to the SDK
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != len(s.Reports) {
		t.Fatalf("%d reports, want %d: %.300v", len(reports), len(s.Reports), reports)
	}
	for i, want := range s.Reports {
		got := reports[i]
		text, failed := got["error"].(string)
		nonRetryable, _ := got["non_retryable"].(bool)
		after, _ := got["retry_after_ms"].(float64)
		if failed != want.Failed || !strings.Contains(text, want.ErrorContains) || nonRetryable != want.NonRetryable ||
			after != want.RetryAfterMS || !failed && !reflect.DeepEqual(got["output"], want.Output) {
			t.Errorf("report %d: %.300v, want %+v", i+1, got, want)
		}
	}
	if n := during.Load(); n < s.DuringReport {
		t.Errorf("%d heartbeats during the report, want at least %d", n, s.DuringReport)
	}
}
