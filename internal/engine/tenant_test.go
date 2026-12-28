package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"
)

// Every Engine method keeps to the caller's tenant; a caller that names none is in the default one, not
// in all of them. A new method that takes a context must be added here.
func TestEveryMethodKeepsToItsTenant(t *testing.T) {
	bg := context.Background()
	e, _ := newEngine(t)
	acme := engine.WithNamespace(bg, "acme")
	secret := json.RawMessage(`"secret"`)
	wf := spec.Workflow{Name: "secret-wf", Steps: []spec.Step{
		{ID: "a", Queue: "q"}, {ID: "b", Queue: "q"}, {ID: "s", Type: spec.SignalWait, Signal: "go"}}}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := e.RegisterWorkflow(acme, wf)
	must(err)
	_, err = e.PutSchedule(acme, engine.Schedule{Name: "nightly", Workflow: wf.Name, Cron: "@yearly", Input: secret})
	must(err)
	run, err := e.StartExecution(acme, engine.StartRequest{Workflow: wf.Name, Input: secret})
	must(err)
	var held [2]*engine.Task
	for i := range held {
		held[i], err = e.Poll(acme, "w", []string{"q"}, time.Second)
		must(err)
	}
	a, b := held[0], held[1]
	ended, err := e.StartExecution(acme, engine.StartRequest{Workflow: wf.Name, Input: secret})
	must(err)
	c, err := e.Poll(acme, "w", []string{"q"}, time.Second)
	must(err)
	must(e.CompleteTask(acme, c.ID, c.FencingToken, json.RawMessage(`"`+strings.Repeat("secret", 20_000)+`"`)))
	must(e.Cancel(acme, ended))
	x, err := e.GetExecution(acme, ended)
	must(err)
	var ref struct {
		Blob string `json:"$blob"`
	}
	for _, s := range x.Steps {
		if s.StepID == c.StepID {
			must(json.Unmarshal(s.Output, &ref))
		}
	}

	// Starts with the methods that belong to no tenant.
	tested := map[string]bool{
		"RegisterWorkflow": true,                                                                                                                 // creates in the caller's own namespace: TestTenantsMayShareNames
		"Run":              true, "SweepOnce": true, "FireTimersOnce": true, "ArchiveOnce": true, "DeleteOnce": true, "StartScheduledOnce": true, // TestBackgroundWorkCoversEveryTenant
		"Ping": true, "Authenticate": true,
		"CreateKey": true, "RevokeKey": true, "SetQuota": true, // the operator's shell only
	}

	type call func(context.Context) (any, error)
	none := func(f func(context.Context) error) call {
		return func(ctx context.Context) (any, error) { return nil, f(ctx) }
	}
	// Changes come last, in an order that lets acme itself make every one of them afterwards.
	for _, m := range []struct {
		name string
		list bool // answers others with nothing instead of ErrNotFound
		call call
	}{
		{"GetWorkflow", false, func(ctx context.Context) (any, error) { return e.GetWorkflow(ctx, wf.Name, 1) }},
		{"GetExecution", false, func(ctx context.Context) (any, error) { return e.GetExecution(ctx, run) }},
		{"History", false, func(ctx context.Context) (any, error) { return e.History(ctx, run) }},
		{"Attempts", false, func(ctx context.Context) (any, error) { return e.Attempts(ctx, run) }},
		{"GetBlob", false, func(ctx context.Context) (any, error) { return e.GetBlob(ctx, ref.Blob) }},
		{"Workers", true, func(ctx context.Context) (any, error) { return e.Workers(ctx) }},
		{"ListExecutions", true, func(ctx context.Context) (any, error) { return e.ListExecutions(ctx, "", "", "", 10) }},
		{"ListExecutions", false, func(ctx context.Context) (any, error) { return e.ListExecutions(ctx, "", "", ended, 10) }},
		{"Schedules", true, func(ctx context.Context) (any, error) { return e.Schedules(ctx) }},
		{"PutSchedule", false, func(ctx context.Context) (any, error) {
			return e.PutSchedule(ctx, engine.Schedule{Name: "mine", Workflow: wf.Name, Cron: "@yearly"})
		}},
		{"DeleteSchedule", false, none(func(ctx context.Context) error { return e.DeleteSchedule(ctx, "nightly") })},
		{"CountExecutions", true, func(ctx context.Context) (any, error) { return e.CountExecutions(ctx, time.Time{}) }},
		{"Heartbeat", false, func(ctx context.Context) (any, error) { return e.Heartbeat(ctx, a.ID, a.FencingToken) }},
		{"SaveMemo", false, func(ctx context.Context) (any, error) {
			return e.SaveMemo(ctx, a.ID, a.FencingToken, "k", secret, engine.Usage{})
		}},
		{"Signal", false, none(func(ctx context.Context) error { return e.Signal(ctx, run, "other", nil, "k") })},
		{"CompleteTask", false, none(func(ctx context.Context) error { return e.CompleteTask(ctx, a.ID, a.FencingToken, secret) })},
		{"FailTask", false, none(func(ctx context.Context) error { return e.FailTask(ctx, b.ID, b.FencingToken, "x", false, 0) })},
		{"Cancel", false, none(func(ctx context.Context) error { return e.Cancel(ctx, run) })},
		{"Retry", false, func(ctx context.Context) (any, error) { return e.Retry(ctx, ended) }},
		{"StartExecution", false, func(ctx context.Context) (any, error) {
			return e.StartExecution(ctx, engine.StartRequest{Workflow: wf.Name})
		}},
		{"Poll", true, func(ctx context.Context) (any, error) { return e.Poll(ctx, "w", []string{"q"}, 20*time.Millisecond) }},
	} {
		tested[m.name] = true
		empty := func(v any) bool {
			rv := reflect.ValueOf(v)
			return rv.Kind() == reflect.Pointer && rv.IsNil() || rv.Kind() != reflect.Pointer && rv.Len() == 0
		}
		for who, ctx := range map[string]context.Context{"globex": engine.WithNamespace(bg, "globex"), "nobody": bg} {
			out, err := m.call(ctx)
			if m.list && (err != nil || !empty(out)) {
				t.Errorf("%s as %s: %v, %v; want nothing", m.name, who, out, err)
			} else if !m.list && !errors.Is(err, engine.ErrNotFound) {
				t.Errorf("%s as %s: %v, want ErrNotFound", m.name, who, err)
			}
		}
		if out, err := m.call(acme); err != nil || m.list && empty(out) {
			t.Errorf("%s as acme itself: %v, %v", m.name, out, err)
		}
	}

	ctxType := reflect.TypeFor[context.Context]()
	for typ, i := reflect.TypeOf(e), 0; i < typ.NumMethod(); i++ {
		if m := typ.Method(i); m.Type.NumIn() > 1 && m.Type.In(1) == ctxType && !tested[m.Name] {
			t.Errorf("%s isn't checked for tenant isolation; add it here", m.Name)
		}
	}
}

// The sweeper and timers act on every tenant's runs, whatever context they are given.
func TestBackgroundWorkCoversEveryTenant(t *testing.T) {
	bg := context.Background()
	e, pool := newEngine(t)
	for _, ns := range []string{"acme", engine.DefaultNamespace} {
		ctx := engine.WithNamespace(bg, ns)
		if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{
			{ID: "a", Queue: "q"}, {ID: "nap", Type: spec.Timer, DurationMS: 1}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wf"}); err != nil {
			t.Fatal(err)
		}
		if task, err := e.Poll(ctx, "w", []string{"q"}, time.Second); err != nil || task == nil {
			t.Fatal(task, err)
		}
	}
	if _, err := pool.Exec(bg, `UPDATE task SET lease_expires_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	for name, pass := range map[string]func(context.Context) (int, error){"sweep": e.SweepOnce, "timers": e.FireTimersOnce} {
		if n, err := pass(bg); err != nil || n != 2 {
			t.Errorf("%s: %d, %v; want both tenants' work", name, n, err)
		}
	}
}
