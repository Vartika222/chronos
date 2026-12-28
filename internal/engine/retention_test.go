package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"chronos/internal/engine"
	"chronos/spec"
)

// Deleting removes everything about an old run, and nothing about a newer one.
func TestDeleteOldRuns(t *testing.T) {
	ctx := context.Background()
	e, pool := newEngine(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "a", Queue: "q"}, {ID: "b", Queue: "q", DependsOn: []string{"a"}}}})
	must(err)
	req := engine.StartRequest{Workflow: "wf", IdempotencyKey: "order-1"}
	old, err := e.StartExecution(ctx, req)
	must(err)
	task := poll(t, e, "w")
	_, err = e.SaveMemo(ctx, task.ID, task.FencingToken, "llm-1", json.RawMessage(`"hi"`), engine.Usage{CostUSD: 1})
	must(err)
	must(e.Signal(ctx, old, "x", nil, "hook-1"))
	must(e.CompleteTask(ctx, task.ID, task.FencingToken, json.RawMessage(`"`+strings.Repeat("x", engine.BlobThreshold)+`"`)))
	must(e.Cancel(ctx, old))
	retried, err := e.Retry(ctx, old)
	must(err)

	pass := engine.New(pool, nil) // its own engine: passes only when told to
	pass.ArchiveAfter = time.Nanosecond
	if n, err := pass.ArchiveOnce(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err := pass.DeleteOnce(ctx); err != nil || n != 0 {
		t.Fatalf("deleted %d runs with DeleteAfter unset: %v", n, err)
	}
	pass.DeleteAfter = time.Hour
	if n, err := pass.DeleteOnce(ctx); err != nil || n != 0 {
		t.Fatalf("deleted %d runs before their time: %v", n, err)
	}
	pass.DeleteAfter = time.Nanosecond
	if n, err := pass.DeleteOnce(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}

	if _, err := e.GetExecution(ctx, old); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("deleted run: %v, want ErrNotFound", err)
	}
	for _, q := range []string{`run_archive`, `step_memo`, `blob`, `idempotency_record WHERE key NOT LIKE 'chronos:retry:%'`} {
		var n int
		must(pool.QueryRow(ctx, `SELECT count(*) FROM `+q).Scan(&n))
		if n != 0 {
			t.Errorf("%d rows left in %s", n, q)
		}
	}
	x, err := e.GetExecution(ctx, retried)
	must(err)
	if x.Status != engine.StatusRunning || x.RetryOf != "" {
		t.Errorf("the retry is %s, retry_of %q; want it running, naming no deleted run", x.Status, x.RetryOf)
	}
	again, err := e.StartExecution(ctx, req)
	must(err)
	if again == old {
		t.Error("the deleted run's idempotency key still answers with it")
	}
}

// Pages join up without gaps or repeats, even among runs created at the same instant.
func TestListPages(t *testing.T) {
	ctx := context.Background()
	e, pool := newEngine(t)
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wf", Steps: []spec.Step{{ID: "a", Queue: "q"}}}); err != nil {
		t.Fatal(err)
	}
	for range 7 {
		if _, err := e.StartExecution(ctx, engine.StartRequest{Workflow: "wf"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE workflow_execution SET created_at = date_trunc('hour', created_at)`); err != nil {
		t.Fatal(err)
	}
	ids := func(before string, limit int) (out []string) {
		t.Helper()
		xs, err := e.ListExecutions(ctx, "RUNNING", "wf", before, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range xs {
			out = append(out, x.ID)
		}
		return out
	}
	var paged []string
	for page := ids("", 3); len(page) > 0; page = ids(page[len(page)-1], 3) {
		paged = append(paged, page...)
	}
	if all := ids("", 100); len(all) != 7 || !slices.Equal(all, paged) {
		t.Errorf("pages gave %v, want %v", paged, all)
	}
}
