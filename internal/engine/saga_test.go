package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"chronos/examples/payment"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/spec"
)

func pollQ(t *testing.T, e *engine.Engine) *engine.Task {
	t.Helper()
	task, err := e.Poll(context.Background(), "w", []string{"q"}, time.Second)
	if err != nil || task == nil {
		t.Fatalf("poll: task=%v err=%v", task, err)
	}
	return task
}

func complete(t *testing.T, e *engine.Engine, task *engine.Task) {
	t.Helper()
	if err := e.CompleteTask(context.Background(), task.ID, task.FencingToken, nil); err != nil {
		t.Fatalf("complete %s: %v", task.StepID, err)
	}
}

// Started steps are undone newest first, including one still in flight when the workflow failed;
// a step that was scheduled but never claimed, and a step without a handler, are not.
func TestSagaCompensatesStartedStepsNewestFirst(t *testing.T) {
	pool := testdb.New(t)
	e := clockEngine(pool, newClock())
	ctx := context.Background()
	q := func(id, comp string, prio int, deps ...string) spec.Step {
		return spec.Step{ID: id, Queue: "q", Compensate: comp, Priority: prio, DependsOn: deps}
	}
	id := start(t, e, spec.Workflow{Name: "saga", Steps: []spec.Step{
		q("charge", "refund", 0),
		q("a", "undo-a", 4, "charge"), q("b", "undo-b", 3, "charge"), q("c", "", 2, "charge"), q("d", "undo-d", 1, "charge"),
	}})

	complete(t, e, pollQ(t, e)) // charge
	complete(t, e, pollQ(t, e)) // a
	inFlight := pollQ(t, e)     // b: claimed, never reports
	c := pollQ(t, e)
	if err := e.FailTask(ctx, c.ID, c.FencingToken, "card declined", true, 0); err != nil {
		t.Fatal(err)
	}
	if s := status(t, e, id); s != "COMPENSATING" {
		t.Fatalf("status = %s, want COMPENSATING", s)
	}
	if err := e.CompleteTask(ctx, inFlight.ID, inFlight.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("late report of in-flight step: %v, want ErrStaleToken", err)
	}
	if err := e.Cancel(ctx, id); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("cancel while compensating: %v, want ErrConflict", err)
	}
	if err := e.Signal(ctx, id, "x", nil, ""); !errors.Is(err, engine.ErrConflict) {
		t.Fatalf("signal while compensating: %v, want ErrConflict", err)
	}

	for _, want := range []struct{ step, activity string }{{"b", "undo-b"}, {"a", "undo-a"}, {"charge", "refund"}} {
		task := pollQ(t, e)
		if task.Compensates != want.step || task.Activity != want.activity || task.IdempotencyKey != id+":"+want.step {
			t.Fatalf("got compensation %+v, want %s by %s", task, want.step, want.activity)
		}
		if want.step == "charge" { // a failed compensation is retried like its step
			if err := e.FailTask(ctx, task.ID, task.FencingToken, "provider down", false, 0); err != nil {
				t.Fatal(err)
			}
			if s := status(t, e, id); s != "COMPENSATING" {
				t.Fatalf("status after a retryable compensation failure = %s", s)
			}
			e.Clock.(*fakeClock).Advance(time.Minute)
			task = pollQ(t, e)
		}
		complete(t, e, task)
	}
	if task, err := e.Poll(ctx, "w", []string{"q"}, 50*time.Millisecond); err != nil || task != nil {
		t.Fatalf("nothing should be left to run, got %+v %v", task, err)
	}

	x, err := e.GetExecution(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if x.Status != "FAILED" || x.Error == "" {
		t.Fatalf("final = %s %q, want FAILED with the step's error", x.Status, x.Error)
	}
	h := checkHistory(t, e, id)
	if n := countEvents(h, "COMPENSATION_SCHEDULED"); n != 3 {
		t.Fatalf("%d compensations scheduled, want 3", n)
	}
	if countEvents(h, "WORKFLOW_COMPENSATING") != 1 || countEvents(h, "WORKFLOW_FAILED") != 1 || h[len(h)-1].Type != "WORKFLOW_FAILED" {
		t.Fatalf("history does not end compensating -> failed once: %v", h)
	}
	if s := stepStatus(t, e, id, "d"); s != "CANCELLED" {
		t.Fatalf("unclaimed step d = %s", s)
	}
}

// A compensation that gives up does not stop the others; the execution ends COMPENSATION_FAILED.
func TestCompensationGivesUpRunsRestAndFlags(t *testing.T) {
	pool := testdb.New(t)
	e := clockEngine(pool, newClock())
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "saga2", Steps: []spec.Step{
		{ID: "charge", Queue: "q", Compensate: "refund"},
		{ID: "reserve", Queue: "q", Compensate: "release", DependsOn: []string{"charge"}},
		{ID: "ship", Queue: "q", DependsOn: []string{"reserve"}},
	}})
	complete(t, e, pollQ(t, e))
	complete(t, e, pollQ(t, e))
	ship := pollQ(t, e)
	if err := e.FailTask(ctx, ship.ID, ship.FencingToken, "no courier", true, 0); err != nil {
		t.Fatal(err)
	}
	release := pollQ(t, e)
	if release.Compensates != "reserve" {
		t.Fatalf("first compensation = %+v", release)
	}
	if err := e.FailTask(ctx, release.ID, release.FencingToken, "warehouse offline", true, 0); err != nil {
		t.Fatal(err)
	}
	// The saga keeps running, so nothing else releases the given-up task: its old holder is fenced off.
	if _, err := e.Heartbeat(ctx, release.ID, release.FencingToken); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("heartbeat after giving up: err = %v, want ErrStaleToken", err)
	}
	refund := pollQ(t, e)
	if refund.Compensates != "charge" {
		t.Fatalf("second compensation = %+v", refund)
	}
	complete(t, e, refund)
	if s := status(t, e, id); s != "COMPENSATION_FAILED" {
		t.Fatalf("status = %s, want COMPENSATION_FAILED", s)
	}
}

// Cancel stops without undoing anything.
func TestCancelDoesNotCompensate(t *testing.T) {
	pool := testdb.New(t)
	e := clockEngine(pool, newClock())
	id := start(t, e, spec.Workflow{Name: "saga3", Steps: []spec.Step{
		{ID: "charge", Queue: "q", Compensate: "refund"}, {ID: "ship", Queue: "q", DependsOn: []string{"charge"}},
	}})
	complete(t, e, pollQ(t, e))
	if err := e.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if s := status(t, e, id); s != "CANCELLED" {
		t.Fatalf("status = %s", s)
	}
	if n := countEvents(checkHistory(t, e, id), "COMPENSATION_SCHEDULED"); n != 0 {
		t.Fatalf("%d compensations after cancel", n)
	}
}

// Phase 6 proof: orders run against the demo payment service while workers die mid-step (so
// steps are delivered again), report twice, and report late. Half the orders fail their check.
// Afterwards every completed order was charged exactly once, every failed order holds no money
// (refunded, voided, or never charged), and duplicate charge requests really happened.
func TestSagaNeverDoubleChargesUnderDuplicateDelivery(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test")
	}
	ledger := payment.NewLedger()
	pay := httptest.NewServer(ledger.Handler())
	defer pay.Close()

	pool := testdb.New(t)
	e := engine.New(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.LeaseTTL, e.SweepInterval, e.PollRecheck = 300*time.Millisecond, 50*time.Millisecond, 20*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go e.Run(ctx)

	fast := &spec.RetryPolicy{MaxAttempts: 20, InitialIntervalMS: 10, BackoffCoefficient: 1}
	wf := spec.Workflow{Name: "checkout", Steps: []spec.Step{
		{ID: "charge", Queue: "pay", Compensate: "refund", Retry: fast},
		{ID: "check", Queue: "pay", Retry: fast},
		{ID: "ship", Queue: "pay", Retry: fast, DependsOn: []string{"charge", "check"}},
	}}
	if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
		t.Fatal(err)
	}
	const orders = 40
	ids := make([]string, orders)
	for i := range ids {
		in := fmt.Sprintf(`{"amount": %d, "fail": %t}`, 100+i, i%2 == 1)
		id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "checkout", Input: json.RawMessage(in)})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	post := func(path string, body any) (int, error) {
		b, _ := json.Marshal(body)
		resp, err := http.Post(pay.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			return 0, err
		}
		_ = resp.Body.Close()
		return resp.StatusCode, nil
	}
	var diedOnce atomic.Bool
	work := func(task *engine.Task) (die bool, fail string, nonRetryable bool) {
		var in struct {
			Amount int  `json:"amount"`
			Fail   bool `json:"fail"`
		}
		_ = json.Unmarshal(task.Input, &in)
		switch task.Activity {
		case "charge":
			time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond) // a slow network: may land after a refund, or after the lease ran out
			code, err := post("/charges", map[string]any{"key": task.IdempotencyKey, "amount": in.Amount})
			if err != nil {
				return false, err.Error(), false
			}
			if code == http.StatusConflict {
				return false, "voided", true
			}
			if in.Amount == 100 && diedOnce.CompareAndSwap(false, true) {
				return true, "", false // order 0 completes only after a second delivery, so a duplicate always happens
			}
		case "refund":
			if _, err := post("/refunds", map[string]any{"key": task.IdempotencyKey}); err != nil {
				return false, err.Error(), false
			}
		case "check":
			time.Sleep(time.Duration(rand.IntN(200)) * time.Millisecond) // sometimes charge is still in flight when this fails
			if in.Fail {
				return false, "fraud suspected", true
			}
		}
		return rand.IntN(5) == 0, "", false // 1 in 5: the worker dies after its side effect, before reporting
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				task, err := e.Poll(ctx, fmt.Sprintf("w%d", w), []string{"pay"}, 100*time.Millisecond)
				if err != nil || task == nil {
					continue
				}
				die, fail, nonRetryable := work(task)
				switch {
				case die:
					continue // no report, no heartbeat: the lease expires and the step is delivered again
				case fail != "":
					_ = e.FailTask(ctx, task.ID, task.FencingToken, fail, nonRetryable, 0)
				default:
					_ = e.CompleteTask(ctx, task.ID, task.FencingToken, nil)
					if rand.IntN(10) == 0 {
						_ = e.CompleteTask(ctx, task.ID, task.FencingToken, nil) // duplicate report: rejected
					}
				}
			}
		}()
	}

	deadline := time.Now().Add(90 * time.Second)
	final := map[string]string{}
	for len(final) < orders {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d orders finished", len(final), orders)
		}
		for _, id := range ids {
			if s := status(t, e, id); s == "COMPLETED" || s == "FAILED" || s == "COMPENSATION_FAILED" {
				final[id] = s
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	charges := ledger.Snapshot()
	dupes, refunded, voided := 0, 0, 0
	for i, id := range ids {
		c, ok := charges[id+":charge"]
		if c.Requests > 1 {
			dupes++
		}
		switch final[id] {
		case "COMPLETED":
			if i%2 == 1 || !ok || c.State != "charged" || c.Amount != 100+i {
				t.Errorf("order %d completed but its charge is %+v (present %v)", i, c, ok)
			}
		case "FAILED":
			if i%2 == 0 || ok && c.State == "charged" {
				t.Errorf("order %d failed but still holds money: %+v", i, c)
			}
			if c.State == "refunded" {
				refunded++
			}
			if c.State == "voided" {
				voided++
			}
		default:
			t.Errorf("order %d ended %s", i, final[id])
		}
	}
	if dupes == 0 {
		t.Fatal("no charge was delivered twice; the test exercised nothing")
	}
	t.Logf("%d orders: %d charges delivered more than once, %d refunded, %d voided before a late charge; money moved once per order", orders, dupes, refunded, voided)
}
