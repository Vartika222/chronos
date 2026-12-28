package spec

import (
	"strings"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	step := func(id string, deps ...string) Step { return Step{ID: id, Queue: "q", DependsOn: deps} }
	cases := []struct {
		name  string
		steps []Step
		want  string // substring of error; "" = valid
	}{
		{"diamond", []Step{step("a"), step("b", "a"), step("c", "a"), step("d", "b", "c")}, ""},
		{"cycle", []Step{step("a", "c"), step("b", "a"), step("c", "b")}, "cycle"},
		{"self loop", []Step{step("a", "a")}, "cycle"},
		{"missing dep", []Step{step("a", "nope")}, "unknown step"},
		{"duplicate", []Step{step("a"), step("a")}, "duplicate"},
		{"no queue", []Step{{ID: "a"}}, "queue"},
		{"bad queue", []Step{{ID: "a", Queue: strings.Repeat("q", 129)}}, "queue"},
		{"timer ok", []Step{{ID: "a", Type: Timer, DurationMS: 1000}}, ""},
		{"timer without duration", []Step{{ID: "a", Type: Timer}}, "duration_ms"},
		{"signal ok", []Step{{ID: "a", Type: SignalWait, Signal: "approval"}}, ""},
		{"signal without name", []Step{{ID: "a", Type: SignalWait}}, "signal"},
		{"unknown type", []Step{{ID: "a", Type: "choice", Queue: "q"}}, "unsupported"},
		{"compensate ok", []Step{{ID: "a", Queue: "q", Compensate: "undo-a"}}, ""},
		{"bad compensate", []Step{{ID: "a", Queue: "q", Compensate: "un do"}}, "compensate"},
		{"compensate on timer", []Step{{ID: "a", Type: Timer, DurationMS: 1, Compensate: "x"}}, "only activity"},
		{"provider ok", []Step{{ID: "a", Queue: "q", Provider: "anthropic"}}, ""},
		{"bad provider", []Step{{ID: "a", Queue: "q", Provider: "an thropic"}}, "provider"},
		{"provider on signal", []Step{{ID: "a", Type: SignalWait, Signal: "s", Provider: "x"}}, "only activity"},
		{"expiring signal ok", []Step{{ID: "a", Type: SignalWait, Signal: "s", TimeoutMS: 1000}}, ""},
		{"negative signal timeout", []Step{{ID: "a", Type: SignalWait, Signal: "s", TimeoutMS: -1}}, "timeout_ms"},
		{"priority overflow", []Step{{ID: "a", Queue: "q", Priority: 1 << 31}}, "priority"},
		{"when ok", []Step{step("a"), {ID: "b", Queue: "q", DependsOn: []string{"a"}, When: &Condition{Step: "a", Path: "x.y", Op: ">=", Value: []byte("1")}}}, ""},
		{"when on input ok", []Step{{ID: "a", Queue: "q", When: &Condition{Path: "vip", Value: []byte("true")}}}, ""},
		{"when on a step it doesn't depend on", []Step{step("a"), {ID: "b", Queue: "q", When: &Condition{Step: "a", Value: []byte("1")}}}, "depends_on"},
		{"when with a bad op", []Step{{ID: "a", Queue: "q", When: &Condition{Op: "~", Value: []byte("1")}}}, "unknown op"},
		{"when without a value", []Step{{ID: "a", Queue: "q", When: &Condition{}}}, "value"},
		{"empty", nil, "no steps"},
	}
	for _, c := range cases {
		w := Workflow{Name: "wf", Steps: c.steps}
		err := w.Validate()
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: got %v, want %q", c.name, err, c.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 5, InitialIntervalMS: 100, BackoffCoefficient: 2, MaxIntervalMS: 300}
	for attempt, full := range map[int]time.Duration{1: 100, 2: 200, 3: 300, 4: 300} {
		full *= time.Millisecond
		for range 50 {
			if d := p.Backoff(attempt); d < full/2 || d > full {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, full/2, full)
			}
		}
	}
}
