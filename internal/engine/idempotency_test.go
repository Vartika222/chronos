package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"
)

// Two copies of one request that race past the lookup both get the first one's answer, whatever
// stopped the second: the key's record, the quota, or a run the first copy already finished.
func TestRacingDuplicatesGetOneAnswer(t *testing.T) {
	bg := context.Background()
	e, pool := newEngine(t)
	if _, _, err := e.CreateKey(bg, "acme"); err != nil {
		t.Fatal(err)
	}
	acme := engine.WithNamespace(bg, "acme")
	wait := spec.Workflow{Name: "wait", Steps: []spec.Step{{ID: "w", Type: spec.SignalWait, Signal: "go"}}}
	if _, err := e.RegisterWorkflow(acme, wait); err != nil {
		t.Fatal(err)
	}
	if err := e.SetQuota(bg, "acme", 1); err != nil {
		t.Fatal(err)
	}
	waiting := start(t, e, wait)
	cancelled := start(t, e, wait)
	if err := e.Cancel(bg, cancelled); err != nil {
		t.Fatal(err)
	}
	for name, send := range map[string]func() (string, error){
		"start": func() (string, error) {
			return e.StartExecution(bg, engine.StartRequest{Workflow: "wait", IdempotencyKey: "k"})
		},
		"start for the last quota slot": func() (string, error) {
			return e.StartExecution(acme, engine.StartRequest{Workflow: "wait", IdempotencyKey: "k"})
		},
		"signal that completes the run": func() (string, error) { return waiting, e.Signal(bg, waiting, "go", nil, "k") },
		"run retry":                     func() (string, error) { return e.Retry(bg, cancelled) },
	} {
		tx, err := pool.Begin(bg) // blocks changes to runs but not reads, so both copies pass the lookup
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(bg, `LOCK TABLE workflow_execution IN EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		var ids [2]string
		var errs [2]error
		var wg sync.WaitGroup
		for i := range ids {
			wg.Go(func() { ids[i], errs[i] = send() })
		}
		time.Sleep(300 * time.Millisecond)
		if err := tx.Rollback(bg); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		if errs[0] != nil || errs[1] != nil || ids[0] != ids[1] || ids[0] == "" {
			t.Errorf("%s: %v, %v", name, ids, errs)
		}
	}
	if err := e.Signal(bg, waiting, "go", nil, "other"); !errors.Is(err, engine.ErrConflict) {
		t.Errorf("a new signal to a finished run: %v, want ErrConflict", err)
	}
}

// A client's start key can't land on the record of a signal or a run retry, even spelled the same.
func TestStartKeysStayApartFromTheEnginesOwn(t *testing.T) {
	bg := context.Background()
	e, _ := newEngine(t)
	for _, ns := range []string{engine.DefaultNamespace, "acme"} {
		ctx := engine.WithNamespace(bg, ns)
		if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "w", Type: spec.SignalWait, Signal: "go"}}}); err != nil {
			t.Fatal(err)
		}
		start := func(key string) string {
			id, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wf", IdempotencyKey: key})
			if err != nil {
				t.Fatalf("%s, key %q: %v", ns, key, err)
			}
			return id
		}
		run := start("")
		bySignal, byRetry := start("signal:"+run+":k"), start("chronos:retry:"+run)
		if start("signal:"+run+":k") != bySignal || start("chronos:retry:"+run) != byRetry {
			t.Errorf("%s: a repeated start made a second run", ns)
		}
		if err := e.Signal(ctx, run, "nobody-waits", nil, "k"); err != nil {
			t.Errorf("%s: signal: %v", ns, err)
		}
		if err := e.Signal(engine.WithNamespace(bg, "globex"), run, "nobody-waits", nil, "k"); !errors.Is(err, engine.ErrNotFound) {
			t.Errorf("another tenant repeating %s's signal: %v, want ErrNotFound", ns, err)
		}
		if err := e.Cancel(ctx, run); err != nil {
			t.Fatal(err)
		}
		if id, err := e.Retry(ctx, run); err != nil || id == byRetry {
			t.Errorf("%s: retry returned %s, %v; want a new run", ns, id, err)
		}
	}
}
