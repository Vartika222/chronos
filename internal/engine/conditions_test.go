package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"chronos/internal/engine"
	"chronos/spec"
)

// An order over 100 needs approval, one under doesn't; the two branches meet again at ship.
func TestIfElse(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t)
	when := func(op string) *spec.Condition {
		return &spec.Condition{Step: "price", Path: "order.total", Op: op, Value: json.RawMessage(`100`)}
	}
	wf := spec.Workflow{Name: "wf", Steps: []spec.Step{
		{ID: "ship", Queue: "q", DependsOn: []string{"record", "auto"}}, // listed first: a skip must still reach it
		{ID: "price", Queue: "q"},
		{ID: "approve", Type: spec.SignalWait, Signal: "ok", DependsOn: []string{"price"}, When: when(">")},
		{ID: "record", Queue: "q", DependsOn: []string{"approve"}},
		{ID: "auto", Queue: "q", DependsOn: []string{"price"}, When: when("<=")},
	}}
	big := strings.Repeat("x", engine.BlobThreshold) // stored as a blob, and still readable by a condition
	for _, c := range []struct {
		price string
		want  string
	}{
		{`{"order": {"total": 20}}`, "ship:COMPLETED price:COMPLETED approve:SKIPPED record:SKIPPED auto:COMPLETED"},
		{`{"order": {"total": 500}, "pad": "` + big + `"}`, "ship:COMPLETED price:COMPLETED approve:COMPLETED record:COMPLETED auto:SKIPPED"},
		{`{"order": {"total": "500"}}`, "ship:SKIPPED price:COMPLETED approve:SKIPPED record:SKIPPED auto:SKIPPED"}, // text isn't a number
	} {
		id := start(t, e, wf)
		if err := e.Signal(ctx, id, "ok", nil, ""); err != nil {
			t.Fatal(err)
		}
		for status(t, e, id) == "RUNNING" {
			task := poll(t, e, "w")
			out := json.RawMessage(`{}`)
			if task.StepID == "price" {
				out = json.RawMessage(c.price)
			}
			if err := e.CompleteTask(ctx, task.ID, task.FencingToken, out); err != nil {
				t.Fatal(err)
			}
		}
		x, err := e.GetExecution(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range x.Steps {
			got = append(got, s.StepID+":"+s.Status)
		}
		if g := strings.Join(got, " "); x.Status != engine.StatusCompleted || g != c.want {
			t.Errorf("%.40s: %s, %s; want %s", c.price, x.Status, g, c.want)
		}
		var output map[string]json.RawMessage
		if err := json.Unmarshal(x.Output, &output); err != nil {
			t.Fatal(err)
		}
		if _, ok := output["approve"]; ok != strings.Contains(c.want, "approve:COMPLETED") {
			t.Errorf("the run's output names a skipped step, or misses one that ran: %.200s", x.Output)
		}
		checkHistory(t, e, id)
	}
}

func TestConditions(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t)
	input := `{"n": 9007199254740993, "s": "b", "list": [{"k": 1}], "o": {"a": 1, "b": 2}, "null": null, "$blob": "x"}`
	for i, c := range []struct {
		path, op, value string
		want            bool
	}{
		{"n", "", `9007199254740993`, true},
		{"n", "", `9007199254740992`, false}, // equal as floats
		{"n", ">", `9007199254740992`, true},
		{"s", "<", `"c"`, true},
		{"s", ">", `1`, false},
		{"s", "!=", `1`, true},
		{"list.0.k", "==", `1`, true},
		{"o", "==", `{"b": 2, "a": 1}`, true},
		{"null", "==", `null`, true},
		{"gone.deeper", "==", `null`, true},
		{"gone", "!=", `true`, true},
		{"gone", "<", `5`, false},
	} {
		wf := spec.Workflow{Name: fmt.Sprintf("c%d", i), Steps: []spec.Step{
			{ID: "a", Type: spec.SignalWait, Signal: "never", When: &spec.Condition{Path: c.path, Op: c.op, Value: json.RawMessage(c.value)}}}}
		if _, err := e.RegisterWorkflow(ctx, wf); err != nil {
			t.Fatal(err)
		}
		id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: wf.Name, Input: json.RawMessage(input)})
		if err != nil {
			t.Fatal(err)
		}
		if got := status(t, e, id) == "RUNNING"; got != c.want { // skipped, the run completes at once
			t.Errorf("%s %s %s: %v, want %v", c.path, c.op, c.value, got, c.want)
		}
	}
}
