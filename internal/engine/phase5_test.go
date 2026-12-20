package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/spec"

	"github.com/jackc/pgx/v5/pgxpool"
)

// fakeClock is a test Clock that only moves when told to.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// clockEngine is an engine on clk without background loops, so tests decide when timers fire
// and leases are swept. Several on one pool behave like several servers (or a restart).
func clockEngine(pool *pgxpool.Pool, clk *fakeClock) *engine.Engine {
	e := engine.New(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.Clock = clk
	e.PollRecheck = 20 * time.Millisecond
	return e
}

func newClock() *fakeClock { return &fakeClock{t: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)} }

func fire(t *testing.T, e *engine.Engine) int {
	t.Helper()
	n, err := e.FireTimersOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func stepStatus(t *testing.T, e *engine.Engine, id, step string) string {
	t.Helper()
	x, err := e.GetExecution(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range x.Steps {
		if s.StepID == step {
			return s.Status
		}
	}
	t.Fatalf("no step %s", step)
	return ""
}

func countEvents(h []engine.Event, typ string) int {
	n := 0
	for _, ev := range h {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

// Phase 5 proof: a 24-hour wait, on a test clock, survives a restart and fires exactly once,
// even with two servers firing timers at the same moment.
func TestTimerSurvivesRestartAndFiresOnce(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	clk := newClock()
	before := clockEngine(pool, clk)
	id := start(t, before, spec.Workflow{Name: "wait-a-day", Steps: []spec.Step{
		{ID: "wait", Type: spec.Timer, DurationMS: (24 * time.Hour).Milliseconds()},
		{ID: "after", Queue: "q", DependsOn: []string{"wait"}},
	}})
	if got := stepStatus(t, before, id, "wait"); got != "WAITING" {
		t.Fatalf("wait step is %s, want WAITING", got)
	}
	clk.Advance(24*time.Hour - time.Second)
	if n := fire(t, before); n != 0 {
		t.Fatalf("fired %d timers a second early", n)
	}

	// Restart: the engine that set the timer is gone; two fresh ones share the database.
	a, b := clockEngine(pool, clk), clockEngine(pool, clk)
	clk.Advance(time.Second)
	var wg sync.WaitGroup
	counts := make([]int, 2)
	for i, e := range []*engine.Engine{a, b} {
		wg.Go(func() { counts[i] = fire(t, e) })
	}
	wg.Wait()
	if counts[0]+counts[1] != 1 {
		t.Fatalf("timer fired %d times across two servers, want 1", counts[0]+counts[1])
	}
	if n := fire(t, a); n != 0 {
		t.Fatalf("timer fired again: %d", n)
	}

	task := poll(t, a, "w")
	if task.StepID != "after" {
		t.Fatalf("claimed %s, want after", task.StepID)
	}
	if err := a.CompleteTask(ctx, task.ID, task.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	if got := status(t, a, id); got != "COMPLETED" {
		t.Fatalf("status %s", got)
	}
	h := checkHistory(t, a, id)
	if n := countEvents(h, "TIMER_FIRED"); n != 1 {
		t.Fatalf("%d TIMER_FIRED events, want 1", n)
	}
	for _, ev := range h {
		if ev.Type == "TIMER_FIRED" && !ev.At.Equal(time.Date(2030, 1, 2, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("fired at %v, want exactly 24 h after start on the test clock", ev.At)
		}
	}
}

func TestSignalBufferedBeforeWaitThenDelivered(t *testing.T) {
	ctx := context.Background()
	e, pool := newEngine(t)
	id := start(t, e, spec.Workflow{Name: "approve", Steps: []spec.Step{
		{ID: "draft", Queue: "q"},
		{ID: "approval", Type: spec.SignalWait, Signal: "approved", DependsOn: []string{"draft"}},
		{ID: "ship", Queue: "q", DependsOn: []string{"approval"}},
	}})
	draft := poll(t, e, "w")

	// Arrives while draft is still running, so it is buffered.
	payload := json.RawMessage(`{"by":"ana"}`)
	if err := e.Signal(ctx, id, "approved", payload, "webhook-1"); err != nil {
		t.Fatal(err)
	}
	if err := e.Signal(ctx, id, "approved", payload, "webhook-1"); err != nil {
		t.Fatalf("retried webhook: %v", err)
	}
	if err := e.Signal(ctx, id, "approved", json.RawMessage(`{"by":"bo"}`), "webhook-1"); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("key reused with another payload: %v, want ErrConflict", err)
	}
	var signals int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM signal WHERE execution_id = $1`, id).Scan(&signals); err != nil || signals != 1 {
		t.Fatalf("%d signals stored (err %v), want 1", signals, err)
	}

	if err := e.CompleteTask(ctx, draft.ID, draft.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	ship := poll(t, e, "w") // the buffered signal completed approval in the same transition
	if ship.StepID != "ship" || string(ship.Results["approval"]) != `{"by": "ana"}` {
		t.Fatalf("claimed %s with results %s", ship.StepID, ship.Results)
	}
	if err := e.CompleteTask(ctx, ship.ID, ship.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	if got := status(t, e, id); got != "COMPLETED" {
		t.Fatalf("status %s", got)
	}
	if err := e.Signal(ctx, id, "approved", nil, ""); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("signal to finished execution: %v, want ErrConflict", err)
	}
	checkHistory(t, e, id)
}

func TestSignalToWaitingStep(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t)
	id := start(t, e, spec.Workflow{Name: "gate", Steps: []spec.Step{
		{ID: "gate", Type: spec.SignalWait, Signal: "open"},
		{ID: "go", Queue: "q", DependsOn: []string{"gate"}},
	}})
	if got := stepStatus(t, e, id, "gate"); got != "WAITING" {
		t.Fatalf("gate is %s", got)
	}
	if err := e.Signal(ctx, id, "other", nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := stepStatus(t, e, id, "gate"); got != "WAITING" {
		t.Fatalf("a signal with another name moved gate to %s", got)
	}
	if err := e.Signal(ctx, id, "open", nil, ""); err != nil {
		t.Fatal(err)
	}
	if task := poll(t, e, "w"); task.StepID != "go" {
		t.Fatalf("claimed %s", task.StepID)
	}
	if err := e.Signal(ctx, "00000000-0000-0000-0000-000000000000", "open", nil, ""); !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("unknown execution: %v", err)
	}
}

func startWithTimeout(t *testing.T, e *engine.Engine, wf spec.Workflow, timeout time.Duration) string {
	t.Helper()
	ctx := context.Background()
	if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
		t.Fatal(err)
	}
	id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: wf.Name, Timeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestDeadlineTimesOutExecution(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	id := startWithTimeout(t, e, spec.Workflow{Name: "slow", Steps: []spec.Step{
		{ID: "s", Queue: "q"}, {ID: "t", Queue: "q", DependsOn: []string{"s"}},
	}}, time.Hour)
	x, err := e.GetExecution(ctx, id)
	if err != nil || x.Deadline == nil || !x.Deadline.Equal(clk.Now().Add(time.Hour)) {
		t.Fatalf("deadline %v (err %v), want start + 1 h", x.Deadline, err)
	}
	task := poll(t, e, "w")

	clk.Advance(59 * time.Minute)
	if n := fire(t, e); n != 0 {
		t.Fatalf("deadline fired early")
	}
	clk.Advance(time.Minute)
	if n := fire(t, e); n != 1 {
		t.Fatalf("deadline fired %d times", n)
	}
	if got := status(t, e, id); got != "TIMED_OUT" {
		t.Fatalf("status %s, want TIMED_OUT", got)
	}
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("late result after timeout: %v, want ErrStaleToken", err)
	}
	h := checkHistory(t, e, id)
	if last := h[len(h)-1].Type; last != "WORKFLOW_TIMED_OUT" {
		t.Fatalf("last event %s", last)
	}
}

func TestCompletionCancelsDeadline(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	id := startWithTimeout(t, e, spec.Workflow{Name: "quick", Steps: []spec.Step{{ID: "s", Queue: "q"}}}, time.Hour)
	task := poll(t, e, "w")
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	var pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM timer WHERE execution_id = $1 AND status = 'PENDING'`, id).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("%d pending timers after completion (err %v)", pending, err)
	}
	clk.Advance(2 * time.Hour)
	if n := fire(t, e); n != 0 || status(t, e, id) != "COMPLETED" {
		t.Fatalf("deadline fired on a completed execution")
	}
}

func TestStepTimeoutRetriesAttempt(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	id := start(t, e, spec.Workflow{Name: "capped", Steps: []spec.Step{{ID: "s", Queue: "q", TimeoutMS: 5000,
		Retry: &spec.RetryPolicy{MaxAttempts: 2, BackoffCoefficient: 1}}}})
	first := poll(t, e, "w")

	clk.Advance(4 * time.Second)
	if _, err := e.Heartbeat(ctx, first.ID, first.FencingToken); err != nil {
		t.Fatal(err) // keeps the lease alive, but must not extend the 5 s cap
	}
	clk.Advance(2 * time.Second)
	if n, err := e.SweepOnce(ctx); err != nil || n != 1 {
		t.Fatalf("sweep reclaimed %d (err %v), want the timed-out attempt", n, err)
	}
	second := poll(t, e, "w")
	if second.Attempt != 2 {
		t.Fatalf("attempt %d, want 2", second.Attempt)
	}
	if err := e.CompleteTask(ctx, first.ID, first.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("timed-out attempt's late result: %v, want ErrStaleToken", err)
	}
	if err := e.CompleteTask(ctx, second.ID, second.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	var result string
	if err := pool.QueryRow(ctx, `SELECT result FROM attempt WHERE task_id = $1 AND attempt_no = 1`, first.ID).Scan(&result); err != nil || result != "TIMED_OUT" {
		t.Fatalf("attempt 1 result %q (err %v), want TIMED_OUT", result, err)
	}
	if n := countEvents(checkHistory(t, e, id), "ATTEMPT_TIMED_OUT"); n != 1 {
		t.Fatalf("%d ATTEMPT_TIMED_OUT events", n)
	}
	if got := status(t, e, id); got != "COMPLETED" {
		t.Fatalf("status %s", got)
	}
}

// A backlog bigger than one batch drains in one call: firing 100 per tick capped every server at
// 200 timers/s and held a 100,000-run chaos test at ~190 tasks/s for its last minutes (phase 10).
func TestFireTimersDrainsABacklog(t *testing.T) {
	ctx := context.Background()
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	wf := spec.Workflow{Name: "nap", Steps: []spec.Step{{ID: "wait", Type: spec.Timer, DurationMS: 1000}}}
	if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
		t.Fatal(err)
	}
	for range 250 {
		if _, err := e.StartExecution(ctx, engine.StartRequest{Workflow: wf.Name}); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(time.Second)
	if n := fire(t, e); n != 250 {
		t.Fatalf("fired %d of 250 due timers in one call", n)
	}
	if n := fire(t, e); n != 0 {
		t.Fatalf("fired %d more", n)
	}
}
