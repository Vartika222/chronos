package api_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/sdk/go/chronos"
	"chronos/spec"
)

// Acceptance: a 5-step workflow with a parallel branch runs end to end across 3 workers.
func TestEndToEndWithSDKWorkers(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	ctx, cancel := context.WithCancel(context.Background())
	go e.Run(ctx)
	srv := httptest.NewServer(api.Handler(e, log, "secret"))
	defer srv.Close()
	defer cancel() // runs first: stop workers' long-polls so Close doesn't wait on them

	c := &chronos.Client{URL: srv.URL, APIKey: "secret"}
	q := func(id string, deps ...string) spec.Step { return spec.Step{ID: id, Queue: "orders", DependsOn: deps} }
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "order", Steps: []spec.Step{
		q("validate"), q("reserve", "validate"), q("charge", "validate"), q("ship", "reserve", "charge"), q("notify", "ship"),
	}}); err != nil {
		t.Fatal(err)
	}

	handler := func(ctx context.Context, task *chronos.Task) (any, error) {
		return map[string]any{"step": task.StepID, "saw": len(task.Results)}, nil
	}
	handlers := map[string]chronos.Handler{}
	for _, s := range []string{"validate", "reserve", "charge", "ship", "notify"} {
		handlers[s] = handler
	}
	for i := range 3 {
		w := &chronos.Worker{Client: c, ID: fmt.Sprintf("worker-%d", i), Queues: []string{"orders"}, Handlers: handlers, Concurrency: 4, Log: log}
		go func() { _ = w.Run(ctx) }()
	}

	const n = 30
	ids := make([]string, n)
	for i := range ids {
		var err error
		if ids[i], err = c.Start(ctx, "order", map[string]int{"order": i}, fmt.Sprintf("order-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	// A retried start with the same key returns the same execution.
	if again, err := c.Start(ctx, "order", map[string]int{"order": 0}, "order-0"); err != nil || again != ids[0] {
		t.Fatalf("idempotent start: %s, %v (want %s)", again, err, ids[0])
	}

	deadline := time.Now().Add(20 * time.Second)
	for _, id := range ids {
		for {
			x, err := c.GetExecution(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if x.Status == "COMPLETED" {
				if len(x.Output) != 5 {
					t.Errorf("%s output has %d steps", id, len(x.Output))
				}
				break
			}
			if x.Status != "RUNNING" || time.Now().After(deadline) {
				t.Fatalf("execution %s: %+v", id, x)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	var attempts, tasks, workers int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT task_id), count(DISTINCT worker_id) FROM attempt`).
		Scan(&attempts, &tasks, &workers); err != nil {
		t.Fatal(err)
	}
	if tasks != n*5 || attempts != tasks {
		t.Errorf("attempts=%d tasks=%d, want exactly one attempt for each of %d tasks", attempts, tasks, n*5)
	}
	if workers != 3 {
		t.Errorf("work spread over %d workers, want 3", workers)
	}
}

func TestAPIErrors(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(api.Handler(engine.New(pool, log), log, "secret"))
	defer srv.Close()
	ctx := context.Background()

	var he *chronos.HTTPError
	bad := &chronos.Client{URL: srv.URL, APIKey: "wrong"}
	if _, err := bad.GetExecution(ctx, "x"); !errors.As(err, &he) || he.Status != http.StatusUnauthorized {
		t.Errorf("wrong key: %v", err)
	}
	c := &chronos.Client{URL: srv.URL, APIKey: "secret"}
	if _, err := c.GetExecution(ctx, "not-a-uuid"); !errors.As(err, &he) || he.Status != http.StatusNotFound {
		t.Errorf("bad id: %v", err)
	}
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "cyc", Steps: []spec.Step{{ID: "a", Queue: "q", DependsOn: []string{"a"}}}}); !errors.As(err, &he) || he.Status != http.StatusBadRequest {
		t.Errorf("cyclic workflow: %v", err)
	}
	if _, err := c.Start(ctx, "missing", nil, ""); !errors.As(err, &he) || he.Status != http.StatusNotFound {
		t.Errorf("unknown workflow: %v", err)
	}
}

func TestSignalAndTimeoutOverHTTP(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	srv := httptest.NewServer(api.Handler(e, log, ""))
	defer srv.Close()
	ctx := context.Background()
	c := &chronos.Client{URL: srv.URL}
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "gate", Steps: []spec.Step{
		{ID: "gate", Type: spec.SignalWait, Signal: "open"},
		{ID: "go", Queue: "q", DependsOn: []string{"gate"}},
	}}); err != nil {
		t.Fatal(err)
	}
	id, err := c.StartWith(ctx, "gate", nil, chronos.StartOptions{Timeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if x, err := e.GetExecution(ctx, id); err != nil || x.Deadline == nil {
		t.Fatalf("timeout_ms not applied: %+v, %v", x, err)
	}
	for range 2 { // retried webhook
		if err := c.Signal(ctx, id, "open", map[string]string{"by": "ana"}, "hook-1"); err != nil {
			t.Fatal(err)
		}
	}
	x, err := c.GetExecution(ctx, id)
	if err != nil || x.Steps[0].Status != "COMPLETED" {
		t.Fatalf("gate not opened: %+v, %v", x, err)
	}
	var he *chronos.HTTPError
	if err := c.Signal(ctx, id, "bad name!", nil, ""); !errors.As(err, &he) || he.Status != http.StatusBadRequest {
		t.Fatalf("invalid signal name: %v, want 400", err)
	}
	if err := c.Signal(ctx, "00000000-0000-0000-0000-000000000000", "open", nil, ""); !errors.As(err, &he) || he.Status != http.StatusNotFound {
		t.Fatalf("unknown execution: %v, want 404", err)
	}
}
