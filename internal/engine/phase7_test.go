package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/spec"
)

func noTask(t *testing.T, e *engine.Engine, why string) {
	t.Helper()
	if task, err := e.Poll(context.Background(), "w", []string{"q"}, 20*time.Millisecond); err != nil || task != nil {
		t.Fatalf("%s: got %+v %v, want no task", why, task, err)
	}
}

// A worker's Retry-After replaces the step's backoff and still counts as an attempt.
func TestRetryAfterReplacesBackoff(t *testing.T) {
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	ctx := context.Background()
	start(t, e, spec.Workflow{Name: "rate", Steps: []spec.Step{{ID: "llm", Queue: "q",
		Retry: &spec.RetryPolicy{MaxAttempts: 2, InitialIntervalMS: 100, BackoffCoefficient: 2}}}})

	task := pollQ(t, e)
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "429", false, -time.Second); !errors.Is(err, engine.ErrInvalid) {
		t.Fatalf("negative retry_after: %v, want ErrInvalid", err)
	}
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "429", false, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	clk.Advance(9 * time.Minute) // well past the 100ms backoff
	noTask(t, e, "before Retry-After")
	clk.Advance(time.Minute)
	if task = pollQ(t, e); task.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2", task.Attempt)
	}
}

// A provider's limit holds across concurrent claims from several servers; other work still flows.
func TestProviderLimitHoldsUnderConcurrentClaims(t *testing.T) {
	pool := testdb.New(t)
	clk := newClock()
	e1, e2 := clockEngine(pool, clk), clockEngine(pool, clk)
	limits := map[string]int{"llm": 2}
	e1.ProviderLimits, e2.ProviderLimits = limits, limits
	ctx := context.Background()
	steps := []spec.Step{{ID: "plain", Queue: "q"}}
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		steps = append(steps, spec.Step{ID: id, Queue: "q", Provider: "llm", Priority: 1})
	}
	start(t, e1, spec.Workflow{Name: "agents", Steps: steps})

	var mu sync.Mutex
	var got []*engine.Task
	var wg sync.WaitGroup
	for i := range 10 {
		e := []*engine.Engine{e1, e2}[i%2]
		wg.Go(func() {
			task, err := e.Poll(ctx, "w", []string{"q"}, 20*time.Millisecond)
			if err != nil {
				t.Error(err)
			}
			if task != nil {
				mu.Lock()
				got = append(got, task)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	llm := 0
	for _, task := range got {
		if task.StepID != "plain" {
			llm++
		}
	}
	if llm != 2 || len(got) != 3 {
		t.Fatalf("claimed %d llm tasks of %d, want 2 llm + plain", llm, len(got))
	}
	for _, task := range got {
		if task.StepID != "plain" {
			complete(t, e1, task) // frees a slot
			break
		}
	}
	if task := pollQ(t, e2); task.StepID == "plain" {
		t.Fatalf("freed slot not reused: got %s", task.StepID)
	}
	noTask(t, e1, "limit reached again")
}

// An approval that arrives in time cancels its expiry; one that doesn't fails the step, and the
// execution compensates what it already did.
func TestExpiringApproval(t *testing.T) {
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	ctx := context.Background()
	wf := func(name string) spec.Workflow {
		return spec.Workflow{Name: name, Steps: []spec.Step{
			{ID: "charge", Queue: "q", Compensate: "refund"},
			{ID: "approve", Type: spec.SignalWait, Signal: "approval", TimeoutMS: 3_600_000, DependsOn: []string{"charge"}},
			{ID: "ship", Queue: "q", DependsOn: []string{"approve"}},
		}}
	}

	inTime := start(t, e, wf("approved"))
	complete(t, e, pollQ(t, e))
	clk.Advance(59 * time.Minute)
	if err := e.Signal(ctx, inTime, "approval", nil, ""); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Hour)
	if n := fire(t, e); n != 0 {
		t.Fatalf("fired %d timers after the approval, want 0 (expiry cancelled)", n)
	}
	if task := pollQ(t, e); task.StepID != "ship" {
		t.Fatalf("got %s, want ship", task.StepID)
	} else {
		complete(t, e, task)
	}
	if s := status(t, e, inTime); s != "COMPLETED" {
		t.Fatalf("approved run = %s", s)
	}

	late := start(t, e, wf("expired"))
	complete(t, e, pollQ(t, e))
	clk.Advance(time.Hour)
	if n := fire(t, e); n != 1 {
		t.Fatalf("fired %d, want the expiry", n)
	}
	if s := stepStatus(t, e, late, "approve"); s != "FAILED" {
		t.Fatalf("approve = %s, want FAILED", s)
	}
	refund := pollQ(t, e)
	if refund.Compensates != "charge" {
		t.Fatalf("got %+v, want the refund of charge", refund)
	}
	complete(t, e, refund)
	x, err := e.GetExecution(ctx, late)
	if err != nil {
		t.Fatal(err)
	}
	if x.Status != engine.StatusFailed || x.Error == "" {
		t.Fatalf("expired run = %s %q, want FAILED with a reason", x.Status, x.Error)
	}
	if err := e.Signal(ctx, late, "approval", nil, ""); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("late approval: %v, want ErrConflict", err)
	}
}

// A retried step gets the calls its earlier attempt saved; the first save of a key wins; a lost
// lease can't save; the execution's usage counts the saved calls, the dead attempt's included.
func TestSavedCallsSurviveARetry(t *testing.T) {
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "agent", Steps: []spec.Step{{ID: "research", Queue: "q", Provider: "llm"}}})

	first := pollQ(t, e)
	u := engine.Usage{InputTokens: 100, OutputTokens: 20, CostUSD: 0.0008}
	if v, err := e.SaveMemo(ctx, first.ID, first.FencingToken, "llm-1", json.RawMessage(`"answer one"`), u); err != nil || string(v) != `"answer one"` {
		t.Fatalf("save: %s %v", v, err)
	}
	if v, err := e.SaveMemo(ctx, first.ID, first.FencingToken, "llm-1", json.RawMessage(`"different"`), u); err != nil || string(v) != `"answer one"` {
		t.Fatalf("second save of the key = %s %v, want the first value", v, err)
	}
	if _, err := e.SaveMemo(ctx, first.ID, first.FencingToken, "", json.RawMessage(`1`), u); !errors.Is(err, engine.ErrInvalid) {
		t.Fatalf("empty key: %v", err)
	}

	clk.Advance(time.Minute) // the worker died: its lease expires and the step is retried
	if n, err := e.SweepOnce(ctx); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if _, err := e.SaveMemo(ctx, first.ID, first.FencingToken, "llm-2", json.RawMessage(`"zombie"`), u); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("save after losing the lease: %v, want ErrStaleToken", err)
	}
	clk.Advance(time.Minute)
	retry := pollQ(t, e)
	if retry.Attempt != 2 || string(retry.Memo["llm-1"]) != `"answer one"` || len(retry.Memo) != 1 {
		t.Fatalf("retry = attempt %d, memo %v; want attempt 2 with llm-1 only", retry.Attempt, retry.Memo)
	}
	if _, err := e.SaveMemo(ctx, retry.ID, retry.FencingToken, "llm-2", json.RawMessage(`"answer two"`), u); err != nil {
		t.Fatal(err)
	}
	complete(t, e, retry)

	x, err := e.GetExecution(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if x.Usage.Calls != 2 || x.Usage.InputTokens != 200 || x.Usage.OutputTokens != 40 || x.Usage.CostUSD < 0.0015 {
		t.Fatalf("usage = %+v, want 2 calls, 200 in, 40 out, $0.0016", x.Usage)
	}
}

// An output over BlobThreshold reaches later steps as a reference to a blob holding it.
func TestLargeOutputIsStoredByReference(t *testing.T) {
	pool := testdb.New(t)
	e := clockEngine(pool, newClock())
	ctx := context.Background()
	start(t, e, spec.Workflow{Name: "report", Steps: []spec.Step{
		{ID: "research", Queue: "q"}, {ID: "publish", Queue: "q", DependsOn: []string{"research"}},
	}})
	big, _ := json.Marshal(strings.Repeat("finding ", engine.BlobThreshold/4))
	research := pollQ(t, e)
	if err := e.CompleteTask(ctx, research.ID, research.FencingToken, big); err != nil {
		t.Fatal(err)
	}
	publish := pollQ(t, e)
	var ref struct {
		Blob  string `json:"$blob"`
		Bytes int    `json:"bytes"`
	}
	if err := json.Unmarshal(publish.Results["research"], &ref); err != nil || ref.Blob == "" || ref.Bytes != len(big) {
		t.Fatalf("research result = %.80s, want a blob reference", publish.Results["research"])
	}
	got, err := e.GetBlob(ctx, ref.Blob)
	if err != nil || len(got) != len(big) {
		t.Fatalf("blob: %d bytes, %v", len(got), err)
	}
	if _, err := e.GetBlob(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("missing blob: %v", err)
	}
}
