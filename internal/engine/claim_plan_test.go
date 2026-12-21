package engine

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"chronos/internal/testdb"
	"chronos/spec"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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

	// Explain what a real Poll sends, so the test can't pass on a query that claims no longer use.
	rec := &recorder{}
	cfg := pool.Config()
	cfg.ConnConfig.Tracer = rec
	traced, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()
	for _, limits := range []map[string]int{nil, {"llm": 4}} {
		rec.sent = nil
		p := New(traced, slog.New(slog.DiscardHandler))
		p.ProviderLimits = limits
		if task, err := p.Poll(ctx, "w", []string{"q"}, 0); err != nil || task == nil {
			t.Fatal(task, err)
		}
		read, claims := 0.0, 0
		for _, q := range rec.sent {
			if !strings.Contains(q.SQL, " task") {
				continue
			}
			if strings.Contains(q.SQL, "SKIP LOCKED") {
				claims++
			}
			var plan []struct{ Plan node }
			err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+q.SQL, q.Args...).Scan(&plan) // really leases another task
			if err != nil {
				t.Fatal(err)
			}
			read += plan[0].Plan.taskRowsRead()
		}
		if claims != 1 || read > 10 {
			t.Errorf("limits %v: %d claims read %.0f task rows from a 3000-task backlog, want about one", limits, claims, read)
		}
	}
}

type recorder struct{ sent []pgx.TraceQueryStartData }

func (r *recorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	r.sent = append(r.sent, d)
	return ctx
}
func (r *recorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A claim needs only the connection it holds: with provider limits it runs in a transaction, and looking
// its definition up on a second connection locked up a fresh server once every connection was claiming.
func TestColdClaimsDoNotWaitForEachOthersConnections(t *testing.T) {
	pool := testdb.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second) // only a lock-up takes this long
	defer cancel()
	conns := int(pool.Config().MaxConns)
	var steps []spec.Step
	for i := range conns {
		steps = append(steps, spec.Step{ID: fmt.Sprintf("s%d", i), Queue: "q", Provider: "free"})
	}
	e := New(pool, slog.New(slog.DiscardHandler))
	if _, err := e.RegisterWorkflow(ctx, spec.Workflow{Name: "wide", Steps: steps}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := e.StartExecution(ctx, StartRequest{Workflow: "wide"}); err != nil {
			t.Fatal(err)
		}
	}
	cold := New(pool, slog.New(slog.DiscardHandler)) // no definitions cached
	cold.ProviderLimits = map[string]int{"llm": 1}
	var wg sync.WaitGroup
	for range 4 * conns {
		wg.Go(func() {
			if _, err := cold.Poll(ctx, "w", []string{"q"}, 0); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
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
