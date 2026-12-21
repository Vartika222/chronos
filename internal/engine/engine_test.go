package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/spec"

	"github.com/jackc/pgx/v5/pgxpool"
)

func newEngine(t *testing.T) (*engine.Engine, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.New(t)
	e := engine.New(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.PollRecheck = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go e.Run(ctx)
	return e, pool
}

func start(t *testing.T, e *engine.Engine, wf spec.Workflow) string {
	t.Helper()
	ctx := context.Background()
	if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
		t.Fatal(err)
	}
	id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: wf.Name, Input: json.RawMessage(`{"order":42}`)})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func poll(t *testing.T, e *engine.Engine, worker string) *engine.Task {
	t.Helper()
	task, err := e.Poll(context.Background(), worker, []string{"q"}, 3*time.Second)
	if err != nil || task == nil {
		t.Fatalf("poll by %s: task=%v err=%v", worker, task, err)
	}
	return task
}

func status(t *testing.T, e *engine.Engine, id string) string {
	t.Helper()
	x, err := e.GetExecution(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return string(x.Status)
}

func fastRetry(max int) *spec.RetryPolicy {
	return &spec.RetryPolicy{MaxAttempts: max, InitialIntervalMS: 10, BackoffCoefficient: 1}
}

// checkHistory asserts seq numbers are 1..n with no gaps and returns event types in order.
func checkHistory(t *testing.T, e *engine.Engine, id string) []engine.Event {
	t.Helper()
	h, err := e.History(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	for i, ev := range h {
		if ev.Seq != i+1 {
			t.Fatalf("history gap: event %d has seq %d", i, ev.Seq)
		}
	}
	return h
}

func TestDAGRunsInDependencyOrder(t *testing.T) {
	e, pool := newEngine(t)
	q := func(id string, deps ...string) spec.Step { return spec.Step{ID: id, Queue: "q", DependsOn: deps} }
	id := start(t, e, spec.Workflow{Name: "diamond", Steps: []spec.Step{
		q("a"), q("b", "a"), q("c", "a"), q("d", "b", "c"), q("e", "d"),
	}})

	ctx := context.Background()
	var mu sync.Mutex
	seen := map[string]*engine.Task{}
	var wg sync.WaitGroup
	for w := range 3 {
		wg.Go(func() {
			worker := fmt.Sprintf("w%d", w)
			for {
				task, err := e.Poll(ctx, worker, []string{"q"}, 500*time.Millisecond)
				if err != nil {
					t.Error(err)
					return
				}
				if task == nil {
					return
				}
				mu.Lock()
				seen[task.StepID] = task
				mu.Unlock()
				out, _ := json.Marshal(map[string]string{"step": task.StepID, "by": worker})
				if err := e.CompleteTask(ctx, task.ID, task.FencingToken, out); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()

	if s := status(t, e, id); s != "COMPLETED" {
		t.Fatalf("status = %s", s)
	}
	if string(seen["a"].Input) != `{"order": 42}` {
		t.Errorf("step input = %s", seen["a"].Input)
	}
	if d := seen["d"]; len(d.Results) != 3 || d.Results["b"] == nil || d.Results["c"] == nil {
		t.Errorf("d should see outputs of a, b, c; got %v", d.Results)
	}
	if k := seen["b"].IdempotencyKey; k != id+":b" {
		t.Errorf("idempotency key = %s", k)
	}

	// d may only be scheduled after both b and c completed.
	pos := map[string]int{}
	for i, ev := range checkHistory(t, e, id) {
		var data struct {
			StepID string `json:"step_id"`
		}
		_ = json.Unmarshal(ev.Data, &data)
		pos[ev.Type+":"+data.StepID] = i
	}
	if pos["STEP_SCHEDULED:d"] < pos["STEP_COMPLETED:b"] || pos["STEP_SCHEDULED:d"] < pos["STEP_COMPLETED:c"] {
		t.Errorf("d scheduled before its dependencies completed: %v", pos)
	}

	var attempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM attempt WHERE result = 'COMPLETED'`).Scan(&attempts); err != nil || attempts != 5 {
		t.Errorf("completed attempts = %d (err %v), want 5", attempts, err)
	}
}

func TestExpiredLeaseIsReclaimedAndZombieFenced(t *testing.T) {
	e, pool := newEngine(t)
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "one", Steps: []spec.Step{{ID: "pay", Queue: "q", Retry: fastRetry(3)}}})

	zombie := poll(t, e, "w1")
	// w1 goes silent: expire its lease instead of waiting 30s.
	if _, err := pool.Exec(ctx, `UPDATE task SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if n, err := e.SweepOnce(ctx); err != nil || n != 1 {
		t.Fatalf("sweep reclaimed %d (err %v), want 1", n, err)
	}

	fresh := poll(t, e, "w2")
	if fresh.ID != zombie.ID || fresh.FencingToken <= zombie.FencingToken || fresh.Attempt != 2 {
		t.Fatalf("reclaimed task: %+v (zombie %+v)", fresh, zombie)
	}
	if err := e.CompleteTask(ctx, zombie.ID, zombie.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("zombie completion: err = %v, want ErrStaleToken", err)
	}
	if _, err := e.Heartbeat(ctx, zombie.ID, zombie.FencingToken); !errors.Is(err, engine.ErrStaleToken) {
		t.Fatalf("zombie heartbeat: err = %v, want ErrStaleToken", err)
	}
	if _, err := e.Heartbeat(ctx, fresh.ID, fresh.FencingToken); err != nil {
		t.Fatalf("live heartbeat: %v", err)
	}
	rr := httptest.NewRecorder()
	e.MetricsHandler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`chronos_stale_reports_total{call="report"} 1`, `chronos_stale_reports_total{call="heartbeat"} 1`} {
		if !strings.Contains(rr.Body.String(), want) {
			t.Errorf("metrics lack %s", want)
		}
	}
	if err := e.CompleteTask(ctx, fresh.ID, fresh.FencingToken, json.RawMessage(`{"charged":true}`)); err != nil {
		t.Fatal(err)
	}
	if s := status(t, e, id); s != "COMPLETED" {
		t.Fatalf("status = %s", s)
	}

	rows, _ := pool.Query(ctx, `SELECT worker_id || ':' || result FROM attempt ORDER BY attempt_no`)
	var got []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		got = append(got, s)
	}
	if fmt.Sprint(got) != "[w1:LEASE_EXPIRED w2:COMPLETED]" {
		t.Errorf("attempts = %v", got)
	}
}

func TestRetryFollowsBackoff(t *testing.T) {
	e, pool := newEngine(t)
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "flaky", Steps: []spec.Step{{ID: "s", Queue: "q",
		Retry: &spec.RetryPolicy{MaxAttempts: 3, InitialIntervalMS: 200, BackoffCoefficient: 2}}}})

	for i := 1; i <= 2; i++ {
		task := poll(t, e, "w")
		if err := e.FailTask(ctx, task.ID, task.FencingToken, fmt.Sprintf("boom %d", i), false, 0); err != nil {
			t.Fatal(err)
		}
	}
	task := poll(t, e, "w")
	if task.Attempt != 3 {
		t.Fatalf("attempt = %d", task.Attempt)
	}
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	if s := status(t, e, id); s != "COMPLETED" {
		t.Fatalf("status = %s", s)
	}

	// Each retry waited at least the jittered backoff the coordinator chose, within [d/2, d].
	var retries []int64
	for _, ev := range checkHistory(t, e, id) {
		if ev.Type == "ATTEMPT_FAILED" {
			var d struct {
				RetryInMS int64 `json:"retry_in_ms"`
			}
			_ = json.Unmarshal(ev.Data, &d)
			retries = append(retries, d.RetryInMS)
		}
	}
	if len(retries) != 2 || retries[0] < 100 || retries[0] > 200 || retries[1] < 200 || retries[1] > 400 {
		t.Fatalf("retry delays = %v, want ~[100-200, 200-400]", retries)
	}
	rows, _ := pool.Query(ctx, `
		SELECT extract(epoch FROM next.started_at - prev.ended_at) * 1000
		FROM attempt prev JOIN attempt next ON next.task_id = prev.task_id AND next.attempt_no = prev.attempt_no + 1
		ORDER BY prev.attempt_no`)
	for i := 0; rows.Next(); i++ {
		var gap float64
		_ = rows.Scan(&gap)
		if gap < float64(retries[i]) {
			t.Errorf("retry %d claimed after %.0fms, before its %dms backoff", i+1, gap, retries[i])
		}
	}
}

func TestStepFailureFailsWorkflowAndRevokesSiblings(t *testing.T) {
	e, _ := newEngine(t)
	ctx := context.Background()
	id := start(t, e, spec.Workflow{Name: "fanout", Steps: []spec.Step{
		{ID: "a", Queue: "q", Retry: fastRetry(2)},
		{ID: "b", Queue: "q"},
		{ID: "after", Queue: "q", DependsOn: []string{"a", "b"}},
	}})

	first, second := poll(t, e, "w1"), poll(t, e, "w2")
	a, b := first, second
	if a.StepID != "a" {
		a, b = b, a
	}
	if err := e.FailTask(ctx, a.ID, a.FencingToken, "card declined", false, 0); err != nil {
		t.Fatal(err)
	}
	a = poll(t, e, "w1") // retry
	if err := e.FailTask(ctx, a.ID, a.FencingToken, "card declined", false, 0); err != nil {
		t.Fatal(err)
	}

	x, _ := e.GetExecution(ctx, id)
	if x.Status != "FAILED" {
		t.Fatalf("status = %s", x.Status)
	}
	want := map[string]string{"a": "FAILED", "b": "CANCELLED", "after": "CANCELLED"}
	for _, s := range x.Steps {
		if want[s.StepID] != s.Status {
			t.Errorf("step %s = %s, want %s", s.StepID, s.Status, want[s.StepID])
		}
	}
	if err := e.CompleteTask(ctx, b.ID, b.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Errorf("sibling completion after failure: err = %v, want ErrStaleToken", err)
	}
	h := checkHistory(t, e, id)
	if last := h[len(h)-1].Type; last != "WORKFLOW_FAILED" {
		t.Errorf("last event = %s", last)
	}
}

func TestNonRetryableAndCancel(t *testing.T) {
	e, _ := newEngine(t)
	ctx := context.Background()
	wf := spec.Workflow{Name: "nr", Steps: []spec.Step{{ID: "s", Queue: "q", Retry: fastRetry(5)}}}

	id := start(t, e, wf)
	task := poll(t, e, "w")
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "bad input", true, 0); err != nil {
		t.Fatal(err)
	}
	if s := status(t, e, id); s != "FAILED" {
		t.Fatalf("non-retryable: status = %s", s)
	}

	id = start(t, e, wf)
	task = poll(t, e, "w")
	if err := e.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); !errors.Is(err, engine.ErrStaleToken) {
		t.Errorf("completion after cancel: err = %v", err)
	}
	if err := e.Cancel(ctx, id); !errors.Is(err, engine.ErrConflict) {
		t.Errorf("second cancel: err = %v", err)
	}
	if s := status(t, e, id); s != "CANCELLED" {
		t.Fatalf("status = %s", s)
	}
}

func TestIdempotentStart(t *testing.T) {
	e, pool := newEngine(t)
	ctx := context.Background()
	wf := spec.Workflow{Name: "idem", Steps: []spec.Step{{ID: "s", Queue: "q"}}}
	if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
		t.Fatal(err)
	}
	if v, err := e.RegisterWorkflow(ctx, wf); err != nil || v != 1 {
		t.Fatalf("re-registering identical spec: v=%d err=%v, want 1", v, err)
	}

	req := engine.StartRequest{Workflow: "idem", Input: json.RawMessage(`{"x":1}`), IdempotencyKey: "k1"}
	ids := make([]string, 10)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			var err error
			if ids[i], err = e.StartExecution(ctx, req); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("concurrent duplicate starts returned different ids: %v", ids)
		}
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM workflow_execution`).Scan(&n)
	if n != 1 {
		t.Fatalf("executions = %d, want 1", n)
	}
	req.Input = json.RawMessage(`{"x":2}`)
	if _, err := e.StartExecution(ctx, req); !errors.Is(err, engine.ErrConflict) {
		t.Errorf("key reuse with different input: err = %v, want ErrConflict", err)
	}
}

func TestHigherPriorityClaimedFirst(t *testing.T) {
	e, _ := newEngine(t)
	low := start(t, e, spec.Workflow{Name: "low", Steps: []spec.Step{{ID: "s", Queue: "q"}}})
	high := start(t, e, spec.Workflow{Name: "high", Steps: []spec.Step{{ID: "s", Queue: "q", Priority: 10}}})
	if got := poll(t, e, "w").ExecutionID; got != high {
		t.Fatalf("claimed %s first, want high-priority %s (low was %s)", got, high, low)
	}
}

func TestQueueChangeReachesRegistryWithinThrottle(t *testing.T) {
	e, _ := newEngine(t)
	ctx := context.Background()
	for _, qs := range [][]string{{"a"}, {"a", "b"}} {
		if _, err := e.Poll(ctx, "w", qs, time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	ws, err := e.Workers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 1 || fmt.Sprint(ws[0].Queues) != "[a b]" {
		t.Fatalf("registry = %+v, want worker w on [a b]", ws)
	}
}

// A poller woken for queue A that claims a higher-priority task from queue B must pass the A
// wake-up on. The kick order is random, so a few rounds make the bad order near-certain.
func TestWakeUpPassedOnWhenClaimingAnotherQueue(t *testing.T) {
	e, _ := newEngine(t)
	e.PollRecheck = time.Minute // only a wake-up can deliver the task in time
	ctx := context.Background()
	for round := range 5 {
		qa, qb := fmt.Sprintf("a%d", round), fmt.Sprintf("b%d", round)
		got := make(chan *engine.Task, 2)
		pollInto := func(qs ...string) {
			go func() {
				task, _ := e.Poll(ctx, "w"+qs[0]+fmt.Sprint(len(qs)), qs, 5*time.Second)
				got <- task
			}()
			time.Sleep(200 * time.Millisecond) // let it register as idle, so registration order is fixed
		}
		pollInto(qa, qb) // P1: oldest waiter on A
		pollInto(qa)     // P2: A only
		start(t, e, spec.Workflow{Name: "pass" + fmt.Sprint(round), Steps: []spec.Step{
			{ID: "a", Queue: qa}, {ID: "b", Queue: qb, Priority: 10},
		}})
		for range 2 {
			select {
			case task := <-got:
				if task == nil {
					t.Fatalf("round %d: a poller timed out; the A wake-up was lost", round)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("round %d: the A task was stranded until PollRecheck", round)
			}
		}
	}
}

// A pass that can't finish (here: a locked run; in a failover: a database that stopped answering) gives up
// after PassTimeout instead of hanging its loop, and the next pass does the work.
func TestBackgroundPassesGiveUpWhenTheDatabaseHangs(t *testing.T) {
	pool := testdb.New(t)
	e := engine.New(pool, slog.New(slog.DiscardHandler)) // not Run: its own loops would take the work first
	e.PassTimeout = 200 * time.Millisecond
	ctx := context.Background()
	start(t, e, spec.Workflow{Name: "both", Steps: []spec.Step{
		{ID: "pay", Queue: "q", Retry: fastRetry(3)}, {ID: "nap", Type: spec.Timer, DurationMS: 1}}})
	poll(t, e, "w1")
	if _, err := pool.Exec(ctx, `UPDATE task SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // the timer is due
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM workflow_execution FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	for name, pass := range map[string]func(context.Context) (int, error){"sweep": e.SweepOnce, "timers": e.FireTimersOnce} {
		done := make(chan error, 1)
		go func() { _, err := pass(ctx); done <- err }()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s: err = %v, want deadline exceeded", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s hung", name)
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	e.PassTimeout = 30 * time.Second
	for name, pass := range map[string]func(context.Context) (int, error){"sweep": e.SweepOnce, "timers": e.FireTimersOnce} {
		if n, err := pass(ctx); err != nil || n != 1 {
			t.Errorf("%s after the hang: %d, %v; want 1", name, n, err)
		}
	}
}

// Every move out of LEASED bumps the fencing token, so the status check is never the only guard,
// and the worker that held the lease is rejected afterwards.
func TestEveryMoveOutOfLeasedBumpsToken(t *testing.T) {
	e, pool := newEngine(t)
	ctx := context.Background()
	start(t, e, spec.Workflow{Name: "fence", Steps: []spec.Step{
		{ID: "a", Queue: "q", Retry: fastRetry(2)},
		{ID: "b", Queue: "q", DependsOn: []string{"a"}, Retry: fastRetry(1)},
	}})
	moved := func(task *engine.Task, move string) {
		t.Helper()
		var token int64
		if err := pool.QueryRow(ctx, `SELECT fencing_token FROM task WHERE id = $1`, task.ID).Scan(&token); err != nil {
			t.Fatal(err)
		}
		if token <= task.FencingToken {
			t.Errorf("%s: token %d after the move, want > %d", move, token, task.FencingToken)
		}
		if _, err := e.Heartbeat(ctx, task.ID, task.FencingToken); !errors.Is(err, engine.ErrStaleToken) {
			t.Errorf("%s: old holder's heartbeat err = %v, want ErrStaleToken", move, err)
		}
	}

	task := poll(t, e, "w")
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "flaky", false, 0); err != nil {
		t.Fatal(err)
	}
	moved(task, "requeue")
	task = poll(t, e, "w")
	if err := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); err != nil {
		t.Fatal(err)
	}
	moved(task, "complete")
	task = poll(t, e, "w")
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "fatal", true, 0); err != nil {
		t.Fatal(err)
	}
	moved(task, "give up")
}

// A retry with no delay wakes an idle poller at once instead of leaving the task for PollRecheck.
func TestImmediateRetryWakesIdlePoller(t *testing.T) {
	e, _ := newEngine(t)
	e.PollRecheck = time.Minute // only a wake-up can deliver the retry in time
	ctx := context.Background()
	start(t, e, spec.Workflow{Name: "now", Steps: []spec.Step{{ID: "s", Queue: "q",
		Retry: &spec.RetryPolicy{MaxAttempts: 2, BackoffCoefficient: 1}}}})
	task := poll(t, e, "w1")

	got := make(chan *engine.Task, 1)
	go func() {
		next, _ := e.Poll(ctx, "w2", []string{"q"}, 5*time.Second)
		got <- next
	}()
	time.Sleep(200 * time.Millisecond) // let w2 go idle
	if err := e.FailTask(ctx, task.ID, task.FencingToken, "flaky", false, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case next := <-got:
		if next == nil || next.Attempt != 2 {
			t.Fatalf("w2 got %+v, want attempt 2", next)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the retry was stranded until PollRecheck")
	}
}
