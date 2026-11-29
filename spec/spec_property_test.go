package spec

import (
	"fmt"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

// genDAG draws a random acyclic workflow: step i may only depend on steps before it.
func genDAG(t *rapid.T) Workflow {
	n := rapid.IntRange(1, 12).Draw(t, "steps")
	w := Workflow{Name: "wf"}
	for i := range n {
		s := Step{ID: fmt.Sprintf("s%d", i), Queue: "q"}
		for j := range i {
			if rapid.IntRange(0, 2).Draw(t, fmt.Sprintf("dep%d_%d", i, j)) == 0 {
				s.DependsOn = append(s.DependsOn, fmt.Sprintf("s%d", j))
			}
		}
		w.Steps = append(w.Steps, s)
	}
	return w
}

func TestPropertyAcyclicValidCyclicRejected(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := genDAG(t)
		if err := w.Validate(); err != nil {
			t.Fatalf("acyclic workflow rejected: %v", err)
		}

		var withDeps []int
		for i, s := range w.Steps {
			if len(s.DependsOn) > 0 {
				withDeps = append(withDeps, i)
			}
		}
		if len(withDeps) == 0 {
			return
		}
		// Make one of step i's dependencies depend on i: that closes a cycle.
		i := rapid.SampledFrom(withDeps).Draw(t, "i")
		dep := w.Step(rapid.SampledFrom(w.Steps[i].DependsOn).Draw(t, "dep"))
		dep.DependsOn = append(dep.DependsOn, w.Steps[i].ID)
		if err := w.Validate(); err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("cycle through %s not detected: %v", w.Steps[i].ID, err)
		}
	})
}
