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

func TestSchedule(t *testing.T) {
	ctx := context.Background()
	pool, clk := testdb.New(t), newClock() // 2030-01-01 00:00 UTC
	a, b := clockEngine(pool, clk), clockEngine(pool, clk)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	runs := func() []engine.ExecutionSummary {
		t.Helper()
		xs, err := a.ListExecutions(ctx, "", "", "", 100)
		must(err)
		return xs
	}
	pass := func(wantRuns int) {
		t.Helper()
		var wg sync.WaitGroup // both servers, twice, at once
		for _, e := range []*engine.Engine{a, b, a, b} {
			wg.Go(func() {
				if _, err := e.StartScheduledOnce(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if n := len(runs()); n != wantRuns {
			t.Fatalf("%d runs at %v, want %d", n, clk.Now(), wantRuns)
		}
	}
	_, err := a.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "s", Queue: "q"}}})
	must(err)
	nine := engine.Schedule{Name: "morning", Workflow: "wf", Cron: "CRON_TZ=Asia/Kolkata 0 9 * * *", Input: json.RawMessage(`{"n": 1}`), TimeoutMS: 60_000}
	s, err := a.PutSchedule(ctx, nine)
	must(err)
	if want := time.Date(2030, 1, 1, 3, 30, 0, 0, time.UTC); !s.NextAt.Equal(want) {
		t.Fatalf("next at %v, want %v", s.NextAt, want)
	}

	clk.Advance(3*time.Hour + 29*time.Minute)
	pass(0)
	clk.Advance(time.Minute)
	pass(1)
	x, err := a.GetExecution(ctx, runs()[0].ID)
	must(err)
	if string(x.Input) != `{"n": 1}` || x.Deadline == nil {
		t.Errorf("run has input %s, deadline %v", x.Input, x.Deadline)
	}
	if h := checkHistory(t, a, x.ID); !strings.Contains(string(h[0].Data), `"schedule": "morning"`) {
		t.Errorf("history doesn't name the schedule: %s", h[0].Data)
	}

	// A server that died after starting the run but before moving the schedule on: no second run, even after an edit.
	due := s.NextAt
	_, err = pool.Exec(ctx, `UPDATE schedule SET next_at = $1, last_run_id = '', input = '{"n": 2}'`, due)
	must(err)
	pass(1)
	list, err := a.Schedules(ctx)
	must(err)
	if len(list) != 1 || list[0].LastRunID != x.ID || !list[0].NextAt.Equal(due.Add(24*time.Hour)) {
		t.Errorf("after the crash: %+v", list)
	}

	// Three days without a server: one late run, also if the app puts its schedule again before it starts.
	clk.Advance(3 * 24 * time.Hour)
	_, err = a.PutSchedule(ctx, nine)
	must(err)
	pass(2)
	pass(2)

	// A new cron starts over from now; a deleted schedule stops.
	nine.Cron = "*/5 * * * *"
	_, err = a.PutSchedule(ctx, nine)
	must(err)
	pass(2)
	clk.Advance(5 * time.Minute)
	pass(3)
	must(a.DeleteSchedule(ctx, "morning"))
	clk.Advance(24 * time.Hour)
	pass(3)
	if err := a.DeleteSchedule(ctx, "morning"); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("deleting it again: %v", err)
	}
}

// A tenant at its quota gets its run when a slot is free, and doesn't hold up anyone else's.
func TestScheduleWaitsForQuota(t *testing.T) {
	ctx := context.Background()
	pool, clk := testdb.New(t), newClock()
	e := clockEngine(pool, clk)
	acme := engine.WithNamespace(ctx, "acme")
	if _, _, err := e.CreateKey(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if err := e.SetQuota(ctx, "acme", 1); err != nil {
		t.Fatal(err)
	}
	for _, c := range []context.Context{acme, ctx} {
		if _, err := e.RegisterWorkflow(c, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "s", Queue: "q"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.PutSchedule(c, engine.Schedule{Name: "s", Workflow: "wf", Cron: "@hourly"}); err != nil {
			t.Fatal(err)
		}
	}
	open, err := e.StartExecution(acme, engine.StartRequest{Workflow: "wf"})
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	if n, err := e.StartScheduledOnce(ctx); err != nil || n != 1 {
		t.Fatalf("started %d, %v; want only the default tenant's", n, err)
	}
	if err := e.Cancel(acme, open); err != nil {
		t.Fatal(err)
	}
	if n, err := e.StartScheduledOnce(ctx); err != nil || n != 1 {
		t.Fatalf("started %d, %v; want acme's, now that a slot is free", n, err)
	}
}

func TestBadSchedules(t *testing.T) {
	ctx := context.Background()
	e := clockEngine(testdb.New(t), newClock())
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "s", Queue: "q"}}}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{"", "* * * *", "61 * * * *", "@every 1s", "CRON_TZ=UTC @every 1s", "TZ=0", "CRON_TZ=Mars/Base 0 9 * * *", "0 0 30 2 *"} {
		if _, err := e.PutSchedule(ctx, engine.Schedule{Name: "s", Workflow: "wf", Cron: c}); !errors.Is(err, engine.ErrInvalid) {
			t.Errorf("cron %q: %v, want ErrInvalid", c, err)
		}
	}
	if _, err := e.PutSchedule(ctx, engine.Schedule{Name: "s", Workflow: "none", Cron: "@daily"}); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("unknown workflow: %v", err)
	}
}
