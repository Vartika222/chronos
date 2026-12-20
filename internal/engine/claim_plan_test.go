package engine

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"chronos/internal/testdb"
	"chronos/spec"
)

// A one-queue claim must read about one row, not the whole backlog: with queue = ANY(...) Postgres
// couldn't use the index order, so each claim read and sorted every READY task (found by the
// phase 10 benchmark: claims cost O(backlog) and throughput fell as the queue grew).
func TestOneQueueClaimReadsOneRowNotTheBacklog(t *testing.T) {
	pool := testdb.New(t)
	e := New(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()
	var steps []spec.Step
	for i := range 100 {
		steps = append(steps, spec.Step{ID: fmt.Sprintf("s%d", i), Queue: "q"})
	}
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wide", Steps: steps}); err != nil {
		t.Fatal(err)
	}
	for range 30 { // 3,000 READY tasks
		if _, err := e.StartExecution(ctx, StartRequest{Workflow: "wide"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `ANALYZE task`); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // EXPLAIN ANALYZE really leases the task
	var plan []struct{ Plan node }
	if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+pickOneQueueSQL, "w", []string{"q"}, 30.0, nil).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if read := plan[0].Plan.taskRowsRead(); read > 5 {
		t.Fatalf("claim read %.0f task rows from a 3000-task backlog, want about one", read)
	}
}

type node struct {
	NodeType string  `json:"Node Type"`
	Relation string  `json:"Relation Name"`
	Rows     float64 `json:"Actual Rows"`
	Loops    float64 `json:"Actual Loops"`
	Plans    []node  `json:"Plans"`
}

// taskRowsRead sums the rows that scans of the task table returned, across loops.
func (n node) taskRowsRead() float64 {
	var sum float64
	if n.Relation == "task" && n.NodeType != "ModifyTable" {
		sum = n.Rows * n.Loops
	}
	for _, c := range n.Plans {
		sum += c.taskRowsRead()
	}
	return sum
}
