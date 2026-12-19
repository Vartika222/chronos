package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// A failed run is retried as a new run of the same version, input and timeout, linked both ways, once.
func TestRetryStartsLinkedRun(t *testing.T) {
	e, _ := newEngine(t)
	ctx := context.Background()
	wf := spec.Workflow{Name: "again", Steps: []spec.Step{{ID: "s", Queue: "q", Retry: fastRetry(1)}}}
	id := startWithTimeout(t, e, wf, time.Hour)
	if _, err := e.Retry(ctx, id); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("retry while running: %v, want ErrConflict", err)
	}
	task := poll(t, e, "w")
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "boom", true, 0); err != nil {
		t.Fatal(err)
	}

	retry, err := e.Retry(ctx, id)
	if err != nil || retry == id {
		t.Fatalf("retry = %q, %v", retry, err)
	}
	if again, err := e.Retry(ctx, id); err != nil || again != retry {
		t.Fatalf("second retry = %q, %v; want the first retry %q", again, err, retry)
	}
	old, _ := e.GetExecution(ctx, id)
	x, err := e.GetExecution(ctx, retry)
	if err != nil {
		t.Fatal(err)
	}
	if x.RetryOf != id || old.RetriedBy != retry || x.Status != engine.StatusRunning || x.Version != old.Version ||
		string(x.Input) != string(old.Input) || x.Deadline == nil || x.Deadline.Sub(x.CreatedAt) != time.Hour {
		t.Fatalf("retry %+v of %+v", x, old)
	}
	if _, err := e.Retry(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("retry of unknown run: %v, want ErrNotFound", err)
	}
}

// Each ended attempt becomes a span in the execution's trace, with a child per LLM call it saved;
// metrics count runs, attempts and new LLM usage (a replayed call is not counted again).
func TestAttemptSpansMetricsAndCosts(t *testing.T) {
	e, _ := newEngine(t)
	rec := tracetest.NewSpanRecorder()
	e.Tracer = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)).Tracer("test")
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "obs", Steps: []spec.Step{{ID: "llm", Queue: "q", Retry: fastRetry(2)}}})
	save := func(task *engine.Task, key string, u engine.Usage) {
		t.Helper()
		if _, err := e.SaveMemo(ctx, task.ID, task.FencingToken, key, json.RawMessage(`"answer"`), u); err != nil {
			t.Fatal(err)
		}
	}

	task := poll(t, e, "w1")
	save(task, "c1", engine.Usage{InputTokens: 10, OutputTokens: 5, CostUSD: 0.01, Model: "m1"})
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "crashed", false, 0); err != nil {
		t.Fatal(err)
	}
	task = poll(t, e, "w2")
	save(task, "c1", engine.Usage{InputTokens: 10, OutputTokens: 5, CostUSD: 0.01, Model: "m1"}) // replay: already saved
	save(task, "c2", engine.Usage{InputTokens: 20, OutputTokens: 10, CostUSD: 0.02, Model: "m1"})
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); err != nil {
		t.Fatal(err)
	}

	var attempts, calls []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.SpanContext().TraceID().String() != strings.ReplaceAll(id, "-", "") {
			t.Errorf("span %q is in trace %s, want the execution id", s.Name(), s.SpanContext().TraceID())
		}
		switch s.Name() {
		case "attempt llm":
			attempts = append(attempts, s)
		case "llm m1":
			calls = append(calls, s)
		}
	}
	if len(attempts) != 2 || attempts[0].Status().Code != codes.Error || attempts[0].Status().Description != "crashed" ||
		attempts[1].Status().Code == codes.Error {
		t.Fatalf("attempt spans = %v", attempts)
	}
	if len(calls) != 2 || calls[0].Parent().SpanID() != attempts[0].SpanContext().SpanID() ||
		calls[1].Parent().SpanID() != attempts[1].SpanContext().SpanID() {
		t.Fatalf("llm spans = %v, want one under each attempt", calls)
	}

	rr := httptest.NewRecorder()
	e.MetricsHandler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{
		`chronos_executions_started_total{workflow="obs"} 1`,
		`chronos_executions_finished_total{status="COMPLETED",workflow="obs"} 1`,
		`chronos_attempts_total{result="FAILED"} 1`,
		`chronos_attempts_total{result="COMPLETED"} 1`,
		`chronos_llm_tokens_total{kind="input",model="m1"} 30`,
		`chronos_llm_cost_usd_total{model="m1"} 0.03`,
		`chronos_task_claim_wait_seconds_count 2`,
	} {
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("metrics lack %s", want)
		}
	}

	x, err := e.GetExecution(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(x.Costs) != 1 || x.Costs[0] != (engine.StepCost{StepID: "llm", Model: "m1", Calls: 2, InputTokens: 30, OutputTokens: 15, CostUSD: 0.03}) {
		t.Fatalf("costs = %+v", x.Costs)
	}
}
