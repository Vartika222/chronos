package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"

	"pgregory.net/rapid"
)

// TestPropertyRandomWorkflowsKeepInvariants runs random DAGs against random worker behaviour
// (complete, fail, fail permanently, vanish) and checks the engine's invariants at the end.
func TestPropertyRandomWorkflowsKeepInvariants(t *testing.T) {
	e, pool := newEngine(t)
	ctx := context.Background()
	run := 0

	rapid.Check(t, func(rt *rapid.T) {
		run++
		name := fmt.Sprintf("prop%d", run) // own queue per run, so runs don't see each other's tasks
		n := rapid.IntRange(1, 7).Draw(rt, "steps")
		wf := spec.Workflow{Name: name}
		maxAttempts := map[string]int{}
		for i := range n {
			s := spec.Step{ID: fmt.Sprintf("s%d", i), Queue: name,
				Retry: &spec.RetryPolicy{MaxAttempts: rapid.IntRange(1, 3).Draw(rt, "max"), BackoffCoefficient: 1,
					// 0 retries at once (pollers are kicked); >0 is delayed and found only by PollRecheck
					InitialIntervalMS: rapid.SampledFrom([]int64{0, 0, 30}).Draw(rt, "backoff_ms")}}
			for j := range i {
				if rapid.IntRange(0, 2).Draw(rt, "dep") == 0 {
					s.DependsOn = append(s.DependsOn, fmt.Sprintf("s%d", j))
				}
			}
			maxAttempts[s.ID] = s.Retry.MaxAttempts
			wf.Steps = append(wf.Steps, s)
		}
		if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
			rt.Fatal(err)
		}
		id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: name})
		if err != nil {
			rt.Fatal(err)
		}

		wantFailed := false
		for steps := 0; ; steps++ {
			x, err := e.GetExecution(ctx, id)
			if err != nil {
				rt.Fatal(err)
			}
			if x.Status != "RUNNING" {
				break
			}
			if steps > 100 {
				rt.Fatalf("execution still RUNNING after %d actions: %+v", steps, x)
			}
			task, err := e.Poll(ctx, "w", []string{name}, 2*time.Second)
			if err != nil || task == nil {
				rt.Fatalf("RUNNING execution has no claimable task: %v", err)
			}
			last := task.Attempt >= maxAttempts[task.StepID]
			switch rapid.SampledFrom([]string{"complete", "complete", "complete", "fail", "permanent", "vanish"}).Draw(rt, "action") {
			case "complete":
				err = e.CompleteTask(ctx, task.ID, task.FencingToken, json.RawMessage(`{"ok":true}`))
			case "fail":
				err = e.FailTask(ctx, task.ID, task.FencingToken, "boom", false, 0)
				wantFailed = wantFailed || last
			case "permanent":
				err = e.FailTask(ctx, task.ID, task.FencingToken, "bad", true, 0)
				wantFailed = true
			case "vanish":
				if _, err = pool.Exec(ctx, `UPDATE task SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, task.ID); err == nil {
					_, err = e.SweepOnce(ctx)
				}
				wantFailed = wantFailed || last
				if lateErr := e.CompleteTask(ctx, task.ID, task.FencingToken, nil); !errors.Is(lateErr, engine.ErrStaleToken) {
					rt.Fatalf("zombie result accepted: %v", lateErr)
				}
			}
			if err != nil {
				rt.Fatal(err)
			}
		}

		x, _ := e.GetExecution(ctx, id)
		if want := map[bool]engine.Status{false: "COMPLETED", true: "FAILED"}[wantFailed]; x.Status != want {
			rt.Fatalf("status %s, want %s", x.Status, want)
		}

		// History: gapless, starts once, ends once with the terminal event, deps complete before dependents are scheduled.
		h := checkHistoryR(rt, e, id)
		if h[0].Type != "WORKFLOW_STARTED" || h[len(h)-1].Type != "WORKFLOW_"+string(x.Status) {
			rt.Fatalf("history runs %s .. %s", h[0].Type, h[len(h)-1].Type)
		}
		completedAt := map[string]int{}
		for i, ev := range h {
			var d struct {
				StepID string `json:"step_id"`
			}
			_ = json.Unmarshal(ev.Data, &d)
			switch ev.Type {
			case "STEP_COMPLETED":
				completedAt[d.StepID] = i
			case "STEP_SCHEDULED":
				for _, dep := range wf.Step(d.StepID).DependsOn {
					if _, ok := completedAt[dep]; !ok {
						rt.Fatalf("%s scheduled before dependency %s completed", d.StepID, dep)
					}
				}
			case "WORKFLOW_COMPLETED", "WORKFLOW_FAILED":
				if i != len(h)-1 {
					rt.Fatalf("terminal event at %d of %d", i, len(h))
				}
			}
		}

		// Attempts: at most one success per task, never more than max_attempts, none left open.
		rows, err := pool.Query(ctx, `
			SELECT s.step_id, count(*) FILTER (WHERE a.result = 'COMPLETED'), count(*), count(*) FILTER (WHERE a.ended_at IS NULL)
			FROM attempt a JOIN task t ON t.id = a.task_id JOIN step_execution s ON s.id = t.step_execution_id
			WHERE t.execution_id = $1 GROUP BY s.step_id`, id)
		if err != nil {
			rt.Fatal(err)
		}
		seen := 0
		for rows.Next() {
			var step string
			var ok, total, open int
			if err := rows.Scan(&step, &ok, &total, &open); err != nil {
				rt.Fatal(err)
			}
			seen++
			if ok > 1 || total > maxAttempts[step] || open > 0 || (x.Status == "COMPLETED" && ok != 1) {
				rt.Fatalf("step %s: %d successes, %d attempts (max %d), %d open", step, ok, total, maxAttempts[step], open)
			}
		}
		if err := rows.Err(); err != nil {
			rt.Fatal(err)
		}
		if seen == 0 {
			rt.Fatal("no attempts recorded")
		}
		var live int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM task WHERE execution_id = $1 AND status IN ('READY', 'LEASED')`, id).Scan(&live); err != nil {
			rt.Fatal(err)
		}
		if live != 0 {
			rt.Fatalf("%d tasks still live after %s", live, x.Status)
		}
	})
}

func checkHistoryR(rt *rapid.T, e *engine.Engine, id string) []engine.Event {
	h, err := e.History(context.Background(), id)
	if err != nil {
		rt.Fatal(err)
	}
	for i, ev := range h {
		if ev.Seq != i+1 {
			rt.Fatalf("history gap: event %d has seq %d", i, ev.Seq)
		}
	}
	return h
}
