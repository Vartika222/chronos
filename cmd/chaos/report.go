package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// mustBeZero are the invariant columns that fail the run if not 0 (chaos/invariants.sql).
var mustBeZero = []string{"stuck", "expected_completed", "steps_without_exactly_one_success", "history_gaps",
	"timers_fired_twice", "unexpected_outcomes", "payment_steps_without_one_charge", "failed_orders_not_refunded",
	"completed_orders_refunded"}

type result struct {
	Workflows        int                       `json:"workflows"`
	Workers          int                       `json:"workers"`
	Concurrency      int                       `json:"concurrency"`
	Faults           bool                      `json:"faults"`
	Finished         bool                      `json:"finished"`
	Pass             bool                      `json:"pass"`
	Runs             map[string]map[string]int `json:"runs"` // workflow -> status -> count
	Tasks            int                       `json:"tasks_completed"`
	Seconds          float64                   `json:"seconds"`
	TasksPerSec      float64                   `json:"tasks_per_sec"`
	PeakTasksPerSec  float64                   `json:"peak_tasks_per_sec"` // best 30s bucket
	QueueWaitMS      []float64                 `json:"queue_wait_ms_p50_p95_p99"`
	Invariants       map[string]int64          `json:"invariants"`
	LostAcks         int64                     `json:"lost_acks_injected"`
	StaleRefused     float64                   `json:"stale_reports_refused"` // at least: a killed server loses up to 2s of its counter
	RecoverySec      []float64                 `json:"server_kill_recovery_sec"`
	RecoveryP95      float64                   `json:"server_kill_recovery_p95_sec"`
	LongestGapSec    float64                   `json:"longest_gap_sec"` // longest time in which no task completed (an outage)
	FaultCounts      map[string]int            `json:"fault_counts"`
	TimelineTasksSec []float64                 `json:"timeline_tasks_per_sec_30s"`
	Events           []event                   `json:"events"`
}

func (x *experiment) finish(ctx context.Context, since time.Time, finished bool) error {
	if err := x.dumpLedger(ctx); err != nil {
		return err
	}
	expected := 0
	for i := range x.cfg.n {
		if _, in := shape(i); in["fail_book"] != true {
			expected++
		}
	}
	inv, order, err := invariants(since, expected)
	if err != nil {
		return err
	}
	x.mu.Lock() // a fault goroutine may still be recording its last event
	events := slices.Clone(x.events)
	var stale float64
	for _, v := range x.stale {
		stale += v
	}
	x.mu.Unlock()
	r := result{Workflows: x.cfg.n, Workers: x.cfg.workers, Concurrency: x.cfg.concurrency, Faults: x.cfg.faults,
		Finished: finished, Invariants: inv, LostAcks: x.pay.lostAcks.Load(), Runs: map[string]map[string]int{},
		FaultCounts: map[string]int{}, Events: events, StaleRefused: stale}
	r.Pass = finished
	for _, k := range mustBeZero {
		if inv[k] != 0 {
			r.Pass = false
		}
	}
	for _, e := range events {
		r.FaultCounts[e.Kind]++
	}

	rows, err := x.pool.Query(ctx, `SELECT def_name, status, count(*) FROM workflow_execution
		WHERE created_at >= $1 AND def_name LIKE 'chaos-%' GROUP BY 1, 2`, since)
	if err != nil {
		return err
	}
	for rows.Next() {
		var def, status string
		var c int
		if err := rows.Scan(&def, &status, &c); err != nil {
			return err
		}
		if r.Runs[def] == nil {
			r.Runs[def] = map[string]int{}
		}
		r.Runs[def][status] = c
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// Throughput over completed attempts; queue wait (ready -> claimed: dispatch latency plus time behind a backlog) over tasks delivered
	// once, since a retried task's available_at is its latest retry time, not its first.
	const att = `attempt a JOIN task t ON t.id = a.task_id JOIN workflow_execution x ON x.id = t.execution_id
		WHERE x.created_at >= $1 AND x.def_name LIKE 'chaos-%'`
	var first, last time.Time
	if err := x.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE a.result = 'COMPLETED'), min(a.started_at), max(a.ended_at),
		percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM a.started_at - t.available_at) * 1000)
			FILTER (WHERE a.attempt_no = 1 AND t.attempts = 1)
		FROM `+att, since).Scan(&r.Tasks, &first, &last, &r.QueueWaitMS); err != nil {
		return err
	}
	r.Seconds = last.Sub(first).Seconds()
	if r.Seconds > 0 {
		r.TasksPerSec = float64(r.Tasks) / r.Seconds
	}
	rows, err = x.pool.Query(ctx, `SELECT floor(extract(epoch FROM a.ended_at - $2) / 30)::int, count(*) FROM `+att+
		` AND a.result = 'COMPLETED' GROUP BY 1 ORDER BY 1`, since, first)
	if err != nil {
		return err
	}
	for rows.Next() {
		var b, c int
		if err := rows.Scan(&b, &c); err != nil {
			return err
		}
		for len(r.TimelineTasksSec) <= b {
			r.TimelineTasksSec = append(r.TimelineTasksSec, 0)
		}
		r.TimelineTasksSec[b] = float64(c) / 30
		r.PeakTasksPerSec = max(r.PeakTasksPerSec, float64(c)/30)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if err := x.pool.QueryRow(ctx, `SELECT coalesce(max(gap), 0)::float8 FROM (
		SELECT extract(epoch FROM a.ended_at - lag(a.ended_at) OVER (ORDER BY a.ended_at)) AS gap FROM `+att+` AND a.result = 'COMPLETED') g`,
		since).Scan(&r.LongestGapSec); err != nil {
		return err
	}

	// Recovery after a server kill: until a worker pinned to that server completes a task again.
	for _, e := range events {
		if e.Kind != "server_kill" {
			continue
		}
		var secs *float64
		if err := x.pool.QueryRow(ctx, `SELECT extract(epoch FROM min(ended_at) - $2)::float8 FROM attempt
			WHERE worker_id LIKE $1 AND result = 'COMPLETED' AND ended_at > $2`, e.Target+"-%", e.At).Scan(&secs); err != nil {
			return err
		}
		if secs != nil {
			r.RecoverySec = append(r.RecoverySec, *secs)
		}
	}
	if len(r.RecoverySec) > 0 {
		s := slices.Sorted(slices.Values(r.RecoverySec))
		r.RecoveryP95 = s[min(len(s)-1, int(float64(len(s))*0.95))]
	}

	printResult(r, order)
	if x.cfg.report != "" {
		if err := writeJSON(x.cfg.report, r); err != nil {
			return err
		}
	}
	if !r.Pass {
		return fmt.Errorf("FAIL (logs in %s)", x.dir)
	}
	return nil
}

func printResult(r result, order []string) {
	fmt.Println()
	fmt.Printf("runs:               %v\n", r.Runs)
	fmt.Printf("tasks:              %d completed in %.0fs\n", r.Tasks, r.Seconds)
	fmt.Printf("throughput:         %.0f tasks/s average, %.0f tasks/s best 30s\n", r.TasksPerSec, r.PeakTasksPerSec)
	if len(r.QueueWaitMS) == 3 {
		fmt.Printf("queue wait:         p50 %.1fms  p95 %.1fms  p99 %.1fms (ready -> claimed; includes time behind the backlog)\n", r.QueueWaitMS[0], r.QueueWaitMS[1], r.QueueWaitMS[2])
	}
	fmt.Printf("longest gap:        %.1fs without a completed task\n", r.LongestGapSec)
	if r.Faults { // in a cluster run, deploy/kind injects the faults and nothing scrapes the servers
		fmt.Printf("faults:             %v\n", r.FaultCounts)
		fmt.Printf("stale reports refused (zombies): %.0f\n", r.StaleRefused)
	}
	fmt.Printf("lost acks injected: %d\n", r.LostAcks)
	if len(r.RecoverySec) > 0 {
		fmt.Printf("server kill recovery: p95 %.1fs over %d kills\n", r.RecoveryP95, len(r.RecoverySec))
	}
	fmt.Println("invariants:")
	for _, k := range order {
		mark := ""
		if slices.Contains(mustBeZero, k) {
			mark = "  (must be 0)"
		}
		fmt.Printf("  %-36s %d%s\n", k, r.Invariants[k], mark)
	}
	if r.Pass {
		fmt.Println("PASS")
	}
	var xs, ys []string
	for i, v := range r.TimelineTasksSec {
		xs = append(xs, strconv.FormatFloat(float64(i+1)/2, 'f', -1, 64))
		ys = append(ys, strconv.FormatFloat(v, 'f', 0, 64))
	}
	fmt.Printf("\n```mermaid\nxychart-beta\n  title \"Tasks completed per second (30 s buckets)\"\n  x-axis \"minute\" [%s]\n  y-axis \"tasks/s\"\n  line [%s]\n```\n",
		strings.Join(xs, ", "), strings.Join(ys, ", "))
}

// invariants runs chaos/invariants.sql with psql and returns its columns in order.
func invariants(since time.Time, expected int) (map[string]int64, []string, error) {
	// pgx's pool_* settings (e.g. pool_max_conns) are not libpq parameters; psql rejects them.
	u, err := url.Parse(os.Getenv("DATABASE_URL"))
	if err != nil {
		return nil, nil, err
	}
	q := u.Query()
	for k := range q {
		if strings.HasPrefix(k, "pool_") {
			q.Del(k)
		}
	}
	u.RawQuery = q.Encode()
	out, err := exec.Command("psql", u.String(), "-X", "-q", "--csv", "-v", "ON_ERROR_STOP=1",
		"-v", "since="+since.Format(time.RFC3339Nano), "-v", fmt.Sprintf("expected=%d", expected),
		"-f", "chaos/invariants.sql").Output()
	if err != nil {
		return nil, nil, fmt.Errorf("invariants: %w", err)
	}
	recs, err := csv.NewReader(strings.NewReader(string(out))).ReadAll()
	if err != nil || len(recs) != 2 {
		return nil, nil, fmt.Errorf("invariants: unexpected output %q", out)
	}
	m := map[string]int64{}
	for i, k := range recs[0] {
		if m[k], err = strconv.ParseInt(recs[1][i], 10, 64); err != nil {
			return nil, nil, fmt.Errorf("invariants: %s: %w", k, err)
		}
	}
	return m, recs[0], nil
}

// dumpLedger copies the fake provider's ledger into chaos_charge for the SQL invariants.
func (x *experiment) dumpLedger(ctx context.Context) error {
	// Same table as chaos/invariants.sql creates.
	if _, err := x.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS chaos_charge (
		key text PRIMARY KEY, execution_id uuid NOT NULL, step text NOT NULL, amount int NOT NULL,
		state text NOT NULL, requests int NOT NULL)`); err != nil {
		return err
	}
	var rows [][]any
	x.pay.mu.Lock()
	for k, c := range x.pay.ledger.Snapshot() {
		o := x.pay.owner[k]
		rows = append(rows, []any{k, o[0], o[1], c.Amount, c.State, c.Requests})
	}
	x.pay.mu.Unlock()
	_, err := x.pool.CopyFrom(ctx, pgx.Identifier{"chaos_charge"},
		[]string{"key", "execution_id", "step", "amount", "state", "requests"}, pgx.CopyFromRows(rows))
	return err
}
