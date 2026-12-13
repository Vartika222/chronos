package engine_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/spec"
)

// Every way an execution can end, with and without a step to undo: the final status and the
// WORKFLOW_* events on the way there. charge (undoable when undo) runs, then ship is claimed and
// the execution ends while ship is in flight.
func TestExecutionLifecycle(t *testing.T) {
	pool := testdb.New(t)
	clk := newClock()
	e := clockEngine(pool, clk)
	ctx := context.Background()

	cases := []struct {
		name   string
		undo   bool
		end    string // complete | fail | timeout | cancel
		refund string // what the refund does: complete | give-up ("" = no refund expected)
		want   engine.Status
		events []string
	}{
		{"complete", false, "complete", "", engine.StatusCompleted, []string{"STARTED", "COMPLETED"}},
		{"complete with undo", true, "complete", "", engine.StatusCompleted, []string{"STARTED", "COMPLETED"}},
		{"fail", false, "fail", "", engine.StatusFailed, []string{"STARTED", "FAILED"}},
		{"fail and compensate", true, "fail", "complete", engine.StatusFailed, []string{"STARTED", "COMPENSATING", "FAILED"}},
		{"fail, compensation gives up", true, "fail", "give-up", engine.StatusCompensationFailed, []string{"STARTED", "COMPENSATING", "COMPENSATION_FAILED"}},
		{"timeout", false, "timeout", "", engine.StatusTimedOut, []string{"STARTED", "TIMED_OUT"}},
		{"timeout and compensate", true, "timeout", "complete", engine.StatusTimedOut, []string{"STARTED", "COMPENSATING", "TIMED_OUT"}},
		{"cancel", false, "cancel", "", engine.StatusCancelled, []string{"STARTED", "CANCELLED"}},
		{"cancel does not compensate", true, "cancel", "", engine.StatusCancelled, []string{"STARTED", "CANCELLED"}},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			charge := spec.Step{ID: "charge", Queue: "q"}
			if c.undo {
				charge.Compensate = "refund"
			}
			id := startWithTimeout(t, e, spec.Workflow{Name: fmt.Sprintf("life%d", i), Steps: []spec.Step{
				charge, {ID: "ship", Queue: "q", DependsOn: []string{"charge"}},
			}}, time.Hour)
			complete(t, e, pollQ(t, e))
			ship := pollQ(t, e)

			var err error
			switch c.end {
			case "complete":
				err = e.CompleteTask(ctx, ship.ID, ship.FencingToken, nil)
			case "fail":
				err = e.FailTask(ctx, ship.ID, ship.FencingToken, "no courier", true, 0)
			case "timeout":
				clk.Advance(2 * time.Hour)
				_, err = e.FireTimersOnce(ctx)
			case "cancel":
				err = e.Cancel(ctx, id)
			}
			if err != nil {
				t.Fatalf("%s: %v", c.end, err)
			}

			if c.refund != "" {
				if s := status(t, e, id); s != string(engine.StatusCompensating) {
					t.Fatalf("status before the refund = %s, want COMPENSATING", s)
				}
				refund := pollQ(t, e)
				if refund.Compensates != "charge" {
					t.Fatalf("got %+v, want the refund of charge", refund)
				}
				if c.refund == "give-up" {
					err = e.FailTask(ctx, refund.ID, refund.FencingToken, "provider down", true, 0)
				} else {
					err = e.CompleteTask(ctx, refund.ID, refund.FencingToken, nil)
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			if s := status(t, e, id); s != string(c.want) {
				t.Fatalf("status = %s, want %s", s, c.want)
			}
			var got []string
			for _, ev := range checkHistory(t, e, id) {
				if typ, ok := strings.CutPrefix(ev.Type, "WORKFLOW_"); ok {
					got = append(got, typ)
				}
			}
			if !slices.Equal(got, c.events) {
				t.Fatalf("workflow events = %v, want %v", got, c.events)
			}
			if task, err := e.Poll(ctx, "w", []string{"q"}, 20*time.Millisecond); err != nil || task != nil {
				t.Fatalf("work left after the execution ended: %+v %v", task, err)
			}
		})
	}
}
