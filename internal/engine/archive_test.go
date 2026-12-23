package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"
)

// Archiving moves an ended run's rows out of the busy tables, and nobody reading the run can tell.
func TestArchivedRunsReadTheSame(t *testing.T) {
	ctx := context.Background()
	e, pool := newEngine(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{
		{ID: "pay", Queue: "q", Compensate: "refund", Retry: &spec.RetryPolicy{MaxAttempts: 2, BackoffCoefficient: 1}},
		{ID: "nap", Type: spec.Timer, DurationMS: 1, DependsOn: []string{"pay"}},
		{ID: "ok", Type: spec.SignalWait, Signal: "ok", TimeoutMS: 60_000, DependsOn: []string{"nap"}},
		{ID: "ship", Queue: "q", DependsOn: []string{"ok"}}}})
	must(err)
	start := func() string {
		id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wf", Input: json.RawMessage(`{"n": 1}`)})
		must(err)
		return id
	}
	poll := func() *engine.Task {
		t.Helper()
		task, err := e.Poll(ctx, "w", []string{"q"}, 10*time.Second)
		must(err)
		if task == nil {
			t.Fatal("no task")
		}
		return task
	}
	toShip := func() (string, *engine.Task) { // a run with a failed attempt, a fired timer, a taken and an untaken signal
		id := start()
		task := poll()
		must(e.FailTask(ctx, task.ID, task.FencingToken, "try again", false, time.Millisecond))
		task = poll()
		must(e.CompleteTask(ctx, task.ID, task.FencingToken, json.RawMessage(`{"charge": 12345678901234567890}`)))
		must(e.Signal(ctx, id, "ok", json.RawMessage(`{"by": "ana"}`), ""))
		must(e.Signal(ctx, id, "ok", json.RawMessage(`"late"`), ""))
		return id, poll()
	}
	completed, task := toShip()
	must(e.CompleteTask(ctx, task.ID, task.FencingToken, nil))
	refunded, task := toShip()
	must(e.FailTask(ctx, task.ID, task.FencingToken, "lost", true, 0))
	undo := poll()
	must(e.CompleteTask(ctx, undo.ID, undo.FencingToken, nil))
	cancelled := start()
	must(e.Cancel(ctx, cancelled))
	running := start()

	type view struct {
		Run      *engine.Execution
		History  []engine.Event
		Attempts []engine.Attempt
	}
	read := func(id string) string {
		t.Helper()
		var v view
		var err error
		v.Run, err = e.GetExecution(ctx, id)
		must(err)
		v.History, err = e.History(ctx, id)
		must(err)
		v.Attempts, err = e.Attempts(ctx, id)
		must(err)
		for i := range v.History {
			v.History[i].At = v.History[i].At.UTC()
		}
		for i, a := range v.Attempts {
			v.Attempts[i].StartedAt = a.StartedAt.UTC()
			if a.EndedAt != nil {
				end := a.EndedAt.UTC()
				v.Attempts[i].EndedAt = &end
			}
		}
		b, err := json.Marshal(v)
		must(err)
		return string(b)
	}
	before := map[string]string{}
	for _, id := range []string{completed, refunded, cancelled, running} {
		before[id] = read(id)
	}

	a := engine.New(pool, slog.New(slog.DiscardHandler)) // not Run: its settings change below
	a.ArchiveAfter = time.Hour
	if n, err := a.ArchiveOnce(ctx); n != 0 || err != nil {
		t.Fatalf("archived %d (%v) runs that just ended", n, err)
	}
	a.ArchiveAfter = time.Microsecond
	var wg sync.WaitGroup
	var moved [4]int
	for i := range moved { // as every server does
		wg.Go(func() {
			var err error
			if moved[i], err = a.ArchiveOnce(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := moved[0] + moved[1] + moved[2] + moved[3]; n != 3 {
		t.Errorf("archived %d runs, want the 3 that ended", n)
	}
	for id, was := range before {
		if now := read(id); now != was {
			t.Errorf("run reads differently once archived:\n was %s\n now %s", was, now)
		}
	}
	for _, table := range []string{"step_execution", "task", "history_event", "timer", "signal"} {
		var others int
		must(pool.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE execution_id <> $1`, running).Scan(&others))
		if others != 0 {
			t.Errorf("%s still has %d rows of archived runs", table, others)
		}
	}
	var signals int
	must(pool.QueryRow(ctx, `SELECT jsonb_array_length(signals) FROM run_archive WHERE execution_id = $1`, completed).Scan(&signals))
	if signals != 2 {
		t.Errorf("archive kept %d signals, want 2", signals)
	}

	// An archived run still answers like an ended one.
	if err := e.Signal(ctx, completed, "ok", nil, ""); !errors.Is(err, engine.ErrConflict) {
		t.Errorf("signal: %v, want ErrConflict", err)
	}
	if err := e.CompleteTask(ctx, undo.ID, undo.FencingToken, nil); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("late report: %v, want ErrNotFound", err)
	}
	if _, err := e.Retry(ctx, refunded); err != nil {
		t.Errorf("retry: %v", err)
	}
}

// Pollers that share a claim each get their own task, leased in their own name, and a poller that left gets none.
func TestSharedClaims(t *testing.T) {
	ctx := context.Background()
	e, pool := newEngine(t)
	var steps []spec.Step
	for i := range 200 {
		steps = append(steps, spec.Step{ID: fmt.Sprintf("s%d", i), Queue: "q", Priority: i})
	}
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wide", Steps: steps}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wide"}); err != nil {
		t.Fatal(err)
	}
	gone, leave := context.WithCancel(ctx)
	leave()
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[int64]string{}
	for i := range 150 {
		wg.Go(func() {
			w := fmt.Sprintf("w%d", i)
			if i%3 == 0 {
				if task, err := e.Poll(gone, w, []string{"q"}, time.Second); task != nil || err == nil {
					t.Errorf("a poller that left got %v, %v", task, err)
				}
				return
			}
			task, err := e.Poll(ctx, w, []string{"q"}, time.Second)
			if err != nil || task == nil {
				t.Errorf("%s: %v, %v", w, task, err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			got[task.ID] = w
		})
	}
	wg.Wait()
	owners := map[int64]string{}
	rows, err := pool.Query(ctx, `SELECT id, lease_owner, (SELECT count(*) FROM attempt a WHERE a.task_id = task.id AND a.worker_id = lease_owner)
		FROM task WHERE status = 'LEASED'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var w string
		var attempts int
		if err := rows.Scan(&id, &w, &attempts); err != nil || attempts != 1 {
			t.Fatalf("task %d: %d attempts by its owner, %v", id, attempts, err)
		}
		owners[id] = w
	}
	if len(got) != 100 || !reflect.DeepEqual(got, owners) {
		t.Errorf("%d pollers hold tasks, %d tasks are leased; every poller must get its own", len(got), len(owners))
	}
	var lowest int
	if err := pool.QueryRow(ctx, `SELECT min(priority) FROM task WHERE status = 'LEASED'`).Scan(&lowest); err != nil || lowest != 100 {
		t.Errorf("lowest priority leased: %d, %v; want the 100 highest taken first", lowest, err)
	}
}
