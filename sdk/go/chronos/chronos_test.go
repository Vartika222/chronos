package chronos

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Calls must reuse one keep-alive connection, whether or not they decode a body.
func TestCallsReuseTheConnection(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id": "x"}` + "\n")) // a trailing newline, like json.Encoder writes
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	c := &Client{URL: srv.URL, HTTP: &http.Client{}}
	var out struct{ ID string }
	for range 10 {
		if _, err := c.do(context.Background(), "POST", "/decoded", nil, nil, &out); err != nil {
			t.Fatal(err)
		}
		if _, err := c.do(context.Background(), "POST", "/ignored", nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("20 calls opened %d connections, want 1", n)
	}
}

// shutdownServer hands out one task, after claimed is called, and sends the worker's report to reports.
func shutdownServer(t *testing.T, claimed func()) (*Client, chan map[string]any) {
	t.Helper()
	reports := make(chan map[string]any, 1)
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/poll") && polls.Add(1) == 1:
			claimed()
			_, _ = w.Write([]byte(`{"id": 1, "fencing_token": 1, "activity": "a", "attempt": 1}`))
		case strings.HasSuffix(r.URL.Path, "/poll"):
			<-r.Context().Done()
		case strings.HasSuffix(r.URL.Path, "/complete"):
			var m map[string]any
			_ = json.Unmarshal(body, &m)
			reports <- m
		}
	}))
	t.Cleanup(srv.Close)
	return &Client{URL: srv.URL, HTTP: &http.Client{}}, reports
}

func runToShutdown(t *testing.T, ctx context.Context, w *Worker, reports chan map[string]any) map[string]any {
	t.Helper()
	w.ID, w.Queues, w.Log = "w", []string{"q"}, slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not stop")
	}
	select {
	case r := <-reports:
		return r
	default:
		t.Fatal("worker stopped without reporting its task")
		return nil
	}
}

// Stopping a worker (a deploy, a scale-down) lets the task it is running finish and report its result.
func TestShutdownFinishesTheTaskInFlight(t *testing.T) {
	c, reports := shutdownServer(t, func() {})
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	r := runToShutdown(t, ctx, &Worker{Client: c, Handlers: map[string]Handler{"a": func(ctx context.Context, _ *Task) (any, error) {
		stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return "done", nil
		}
	}}}, reports)
	if r["output"] != "done" || r["error"] != nil {
		t.Fatalf("reported %v, want the handler's output", r)
	}
}

// A task the server hands over just as the worker stops still runs, instead of waiting out its lease.
func TestShutdownKeepsATaskClaimedByTheLastPoll(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	c, reports := shutdownServer(t, func() { stop(); time.Sleep(100 * time.Millisecond) })
	r := runToShutdown(t, ctx, &Worker{Client: c, Handlers: map[string]Handler{
		"a": func(context.Context, *Task) (any, error) { return "done", nil }}}, reports)
	if r["output"] != "done" {
		t.Fatalf("reported %v, want the handler's output", r)
	}
}

// A handler that outlasts Drain has its context cancelled, so a stuck task can't block shutdown.
func TestShutdownCancelsAHandlerAfterDrain(t *testing.T) {
	c, reports := shutdownServer(t, func() {})
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	r := runToShutdown(t, ctx, &Worker{Client: c, Drain: 100 * time.Millisecond, Handlers: map[string]Handler{
		"a": func(ctx context.Context, _ *Task) (any, error) { stop(); <-ctx.Done(); return nil, ctx.Err() }}}, reports)
	if r["error"] == nil {
		t.Fatalf("reported %v, want an error", r)
	}
}
