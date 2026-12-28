// Package spec defines workflow definitions: a DAG of steps, each run by a worker on a task queue.
package spec

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"slices"
	"time"
)

type Workflow struct {
	Name  string `json:"name"`
	Steps []Step `json:"steps"`
}

// Step types.
const (
	Activity   = "activity"    // run by a worker on Queue (the default)
	Timer      = "timer"       // wait DurationMS, durably
	SignalWait = "signal-wait" // wait for an external signal named Signal; its payload becomes the step's output
)

type Step struct {
	ID         string       `json:"id"`
	Type       string       `json:"type,omitempty"`     // Activity (default), Timer or SignalWait
	Activity   string       `json:"activity,omitempty"` // activity: handler name on the worker; defaults to ID
	Queue      string       `json:"queue,omitempty"`    // activity only
	DependsOn  []string     `json:"depends_on,omitempty"`
	Retry      *RetryPolicy `json:"retry,omitempty"`
	Priority   int          `json:"priority,omitempty"`    // activity: higher is claimed first within a queue
	TimeoutMS  int64        `json:"timeout_ms,omitempty"`  // activity: cap on one attempt, heartbeats don't extend it; signal-wait: the step fails if no signal arrives in time (0 = none)
	DurationMS int64        `json:"duration_ms,omitempty"` // timer: how long to wait
	Signal     string       `json:"signal,omitempty"`      // signal-wait: the signal name
	Compensate string       `json:"compensate,omitempty"`  // activity: handler that undoes it if the workflow fails or times out
	When       *Condition   `json:"when,omitempty"`        // run only if this holds; otherwise the step is SKIPPED
	Provider   string       `json:"provider,omitempty"`    // activity: the external provider it calls (e.g. "anthropic"), for per-provider concurrency limits
}

// Condition compares one JSON value of the run with Value, once, when the step's dependencies have settled.
// It is false if Step was skipped. An absent value is null. <, <=, > and >= are false unless both sides
// have the same JSON type.
type Condition struct {
	Step  string          `json:"step,omitempty"` // one of the step's depends_on, whose output to look at; empty = the run's input
	Path  string          `json:"path,omitempty"` // where in it, e.g. "order.total" or "items.0"; empty = all of it
	Op    string          `json:"op,omitempty"`   // == (default), !=, <, <=, > or >=
	Value json.RawMessage `json:"value"`
}

// CompensationSuffix marks a compensation's step id ("charge" + ":compensate"); ':' never appears in a step id.
const CompensationSuffix = ":compensate"

// Kind is the step's type, with the default filled in.
func (s *Step) Kind() string {
	if s.Type == "" {
		return Activity
	}
	return s.Type
}

type RetryPolicy struct {
	MaxAttempts        int     `json:"max_attempts"`
	InitialIntervalMS  int64   `json:"initial_interval_ms"`
	BackoffCoefficient float64 `json:"backoff_coefficient"`
	MaxIntervalMS      int64   `json:"max_interval_ms"`
}

var DefaultRetry = RetryPolicy{MaxAttempts: 3, InitialIntervalMS: 1000, BackoffCoefficient: 2, MaxIntervalMS: 60_000}

var idRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

// Validate checks names, step fields, and that dependencies form a DAG with no missing steps.
func (w *Workflow) Validate() error {
	if !idRe.MatchString(w.Name) {
		return fmt.Errorf("invalid workflow name %q", w.Name)
	}
	if len(w.Steps) == 0 {
		return errors.New("workflow has no steps")
	}
	byID := make(map[string]*Step, len(w.Steps))
	for i := range w.Steps {
		s := &w.Steps[i]
		if !idRe.MatchString(s.ID) {
			return fmt.Errorf("invalid step id %q", s.ID)
		}
		if byID[s.ID] != nil {
			return fmt.Errorf("duplicate step id %q", s.ID)
		}
		switch s.Kind() {
		case Activity:
			if !idRe.MatchString(s.Queue) {
				return fmt.Errorf("step %q: queue is required and must match %s", s.ID, idRe)
			}
			if s.TimeoutMS < 0 {
				return fmt.Errorf("step %q: timeout_ms must not be negative", s.ID)
			}
			if s.Compensate != "" && !idRe.MatchString(s.Compensate) {
				return fmt.Errorf("step %q: compensate must match %s", s.ID, idRe)
			}
			if s.Provider != "" && !idRe.MatchString(s.Provider) {
				return fmt.Errorf("step %q: provider must match %s", s.ID, idRe)
			}
		case Timer:
			if s.DurationMS <= 0 {
				return fmt.Errorf("step %q: timer needs a positive duration_ms", s.ID)
			}
		case SignalWait:
			if !idRe.MatchString(s.Signal) {
				return fmt.Errorf("step %q: signal-wait needs a signal name matching %s", s.ID, idRe)
			}
			if s.TimeoutMS < 0 {
				return fmt.Errorf("step %q: timeout_ms must not be negative", s.ID)
			}
		default:
			return fmt.Errorf("step %q: unsupported type %q", s.ID, s.Type)
		}
		if (s.Compensate != "" || s.Provider != "") && s.Kind() != Activity {
			return fmt.Errorf("step %q: only activity steps can have compensate or provider", s.ID)
		}
		if s.Priority < math.MinInt32 || s.Priority > math.MaxInt32 {
			return fmt.Errorf("step %q: priority must fit in 32 bits", s.ID)
		}
		if r := s.Retry; r != nil && (r.MaxAttempts < 1 || r.InitialIntervalMS < 0 || r.BackoffCoefficient < 1 || r.MaxIntervalMS < 0) {
			return fmt.Errorf("step %q: invalid retry policy", s.ID)
		}
		if err := s.When.validate(s); err != nil {
			return fmt.Errorf("step %q: when: %w", s.ID, err)
		}
		byID[s.ID] = s
	}
	for _, s := range w.Steps {
		for _, d := range s.DependsOn {
			if byID[d] == nil {
				return fmt.Errorf("step %q depends on unknown step %q", s.ID, d)
			}
		}
	}
	// DFS cycle check: 1 = on stack, 2 = done.
	state := map[string]int{}
	var visit func(id string) error
	visit = func(id string) error {
		switch state[id] {
		case 1:
			return fmt.Errorf("cycle through step %q", id)
		case 2:
			return nil
		}
		state[id] = 1
		for _, d := range byID[id].DependsOn {
			if err := visit(d); err != nil {
				return err
			}
		}
		state[id] = 2
		return nil
	}
	for _, s := range w.Steps {
		if err := visit(s.ID); err != nil {
			return err
		}
	}
	return nil
}

func (c *Condition) validate(s *Step) error {
	switch {
	case c == nil:
		return nil
	case c.Step != "" && !slices.Contains(s.DependsOn, c.Step):
		return fmt.Errorf("step %q must be in depends_on", c.Step)
	case !slices.Contains([]string{"", "==", "!=", "<", "<=", ">", ">="}, c.Op):
		return fmt.Errorf("unknown op %q", c.Op)
	case !json.Valid(c.Value):
		return errors.New("value must be JSON")
	}
	return nil
}

func (w *Workflow) Step(id string) *Step {
	for i := range w.Steps {
		if w.Steps[i].ID == id {
			return &w.Steps[i]
		}
	}
	return nil
}

func (s *Step) RetryPolicy() RetryPolicy {
	if s.Retry != nil {
		return *s.Retry
	}
	return DefaultRetry
}

func (s *Step) ActivityName() string {
	if s.Activity != "" {
		return s.Activity
	}
	return s.ID
}

// Backoff returns the delay before the next try after `attempt` failed tries (attempt >= 1),
// exponential with equal jitter: a random value in [d/2, d].
func (p RetryPolicy) Backoff(attempt int) time.Duration {
	d := float64(p.InitialIntervalMS)
	for i := 1; i < attempt; i++ {
		d *= p.BackoffCoefficient
	}
	if p.MaxIntervalMS > 0 && d > float64(p.MaxIntervalMS) {
		d = float64(p.MaxIntervalMS)
	}
	return time.Duration(d/2+rand.Float64()*d/2) * time.Millisecond
}

// ValidID reports whether s is a valid workflow, step, queue or signal name.
func ValidID(s string) bool { return idRe.MatchString(s) }
