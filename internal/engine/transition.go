package engine

import (
	"context"
	"errors"
	"strings"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// A Transition is the only way to change an execution's state. It runs in one transaction, at one
// time (x.now, from Engine.Clock; nil = Postgres now()):
//
//  1. lock what is being changed, execution row first, then task, timer or signal rows (the lock order in engine.go);
//     a leasedTask lock also checks the caller's fencing token (ErrStaleToken);
//  2. reject the change unless the Execution lifecycle allows it (mayChange, lifecycle.go): ErrConflict;
//  3. run change, which writes its own status updates and history events;
//  4. advance: schedule steps whose dependencies are now complete, or complete the workflow;
//  5. commit, then wake idle pollers for the tasks made ready (after commit: ADR 0003) and record
//     metrics and trace spans for what ended (observe.go).
//
// Callers never lock, advance or kick themselves.
func (e *Engine) transition(ctx context.Context, lock lockFn, change func(pgx.Tx, *execution, *taskRow) error) error {
	var x *execution
	var before Status
	now := e.now()
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		var t *taskRow
		var err error
		if x, t, err = lock(ctx, tx, now); err != nil {
			return err
		}
		x.now, before = now, x.status
		if err := mayChange(x, t); err != nil {
			return err
		}
		if err := change(tx, x, t); err != nil {
			return err
		}
		if x.status != StatusRunning {
			return nil // the change ended the workflow (or is compensating it); nothing left to schedule
		}
		return e.advance(ctx, tx, x)
	})
	if err == nil {
		e.kick(x.ready)
		e.observe(ctx, x, before)
	}
	return err
}

// lockFn locks the rows a transition changes and returns the execution (and task, if any).
type lockFn func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error)

// newExecution creates a RUNNING execution of a workflow (version 0 = latest) with every step PENDING.
// A positive timeout sets its deadline and a DEADLINE timer that ends it as TIMED_OUT. retryOf, if set,
// names the run it retries.
func (e *Engine) newExecution(workflow string, version int, input any, timeout time.Duration, retryOf string) lockFn {
	return func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error) {
		ns := namespaceOf(ctx)
		if version == 0 {
			if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM workflow_definition WHERE name = $1 AND namespace = $2`, workflow, ns).Scan(&version); err != nil {
				return nil, nil, err
			}
		}
		wf, err := e.workflow(ctx, tx, ns, workflow, version)
		if err != nil {
			return nil, nil, err
		}
		if err := checkQuota(ctx, tx, ns); err != nil {
			return nil, nil, err
		}
		x := &execution{ns: ns, status: StatusRunning, version: version, wf: wf}
		var deadline *time.Time
		if err := tx.QueryRow(ctx, `
			INSERT INTO workflow_execution (def_name, def_version, status, input, created_at, updated_at, deadline_at, retry_of, namespace)
			SELECT $1, $2, 'RUNNING', $3, n, n, CASE WHEN $5::float8 > 0 THEN n + make_interval(secs => $5) END, nullif($6, '')::uuid, $7
			FROM (SELECT coalesce($4::timestamptz, now()) AS n) t
			RETURNING id, deadline_at`,
			workflow, version, input, now, timeout.Seconds(), retryOf, ns).Scan(&x.id, &deadline); err != nil {
			return nil, nil, err
		}
		b := &pgx.Batch{}
		if deadline != nil {
			b.Queue(`INSERT INTO timer (execution_id, kind, fire_at) VALUES ($1, 'DEADLINE', $2)`, x.id, *deadline)
		}
		createSteps(b, x)
		return x, nil, tx.SendBatch(ctx, b).Close()
	}
}

// existingExecution locks an execution by id.
func (e *Engine) existingExecution(id string) lockFn {
	return func(ctx context.Context, tx pgx.Tx, _ any) (*execution, *taskRow, error) {
		x, err := e.lockExecution(ctx, tx, id)
		return x, nil, err
	}
}

// leasedTask locks a task the caller holds the lease on: ErrStaleToken unless it is still
// LEASED under token (ADR 0002), so a zombie worker's late report changes nothing.
func (e *Engine) leasedTask(id, token int64) lockFn {
	return func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error) {
		x, t, err := e.lockTask(ctx, tx, id, now)
		if err != nil {
			return nil, nil, err
		}
		if t.status != "LEASED" || t.token != token {
			e.metrics.stale.WithLabelValues("report").Inc()
			return nil, nil, ErrStaleToken
		}
		return x, t, nil
	}
}

// anyTask locks a task without a fencing check, for the engine's own changes (the sweeper).
func (e *Engine) anyTask(id int64) lockFn {
	return func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error) {
		return e.lockTask(ctx, tx, id, now)
	}
}

// execution is the locked view of one workflow run that transitions are decided from.
type execution struct {
	id      string
	ns      string // its namespace (tenant.go)
	status  Status
	version int
	wf      *spec.Workflow
	ready   map[string]int // tasks made ready in this transaction, per queue; kicked after commit
	ended   []endedAttempt // attempts ended in this transaction; observed after commit
	now     any            // the transition's time as a SQL parameter (nil = Postgres now())
}

// lockExecution takes the row lock that serialises every transition of one execution. An execution
// outside the caller's namespace is ErrNotFound: this one check covers every change to an existing run.
// Only here does everyNamespace count.
func (e *Engine) lockExecution(ctx context.Context, tx pgx.Tx, id string) (*execution, error) {
	x := &execution{id: id}
	var name string
	a, _ := ctx.Value(namespaceKey{}).(access)
	err := tx.QueryRow(ctx, `SELECT namespace, status, def_name, def_version FROM workflow_execution
		WHERE id = $1 AND ($2 OR namespace = $3) FOR UPDATE`, id, a.every, namespaceOf(ctx)).
		Scan(&x.ns, &x.status, &name, &x.version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	x.wf, err = e.workflow(ctx, tx, x.ns, name, x.version)
	return x, err
}

type taskRow struct {
	id, token, stepExecID int64
	status, stepID        string
	worker                string
	attempts              int
	expired               bool       // lease ran out (no heartbeat)
	timedOut              bool       // attempt passed the step's timeout_ms
	compensates           string     // for a compensation task: the step it undoes
	step                  *spec.Step // for a compensation task: the step it undoes
}

// lockTask locks a task's execution, then the task (see lock order in engine.go).
func (e *Engine) lockTask(ctx context.Context, tx pgx.Tx, taskID int64, now any) (*execution, *taskRow, error) {
	var execID string
	err := tx.QueryRow(ctx, `SELECT execution_id FROM task WHERE id = $1`, taskID).Scan(&execID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, ErrNotFound
	} else if err != nil {
		return nil, nil, err
	}
	x, err := e.lockExecution(ctx, tx, execID)
	if err != nil {
		return nil, nil, err
	}
	t := &taskRow{id: taskID}
	err = tx.QueryRow(ctx, `
		SELECT t.status, t.fencing_token, t.step_execution_id, t.attempts, coalesce(t.lease_owner, ''),
		       coalesce(t.lease_expires_at < coalesce($2::timestamptz, now()), false),
		       coalesce(t.attempt_deadline < coalesce($2::timestamptz, now()), false), s.step_id
		FROM task t JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.id = $1 FOR UPDATE OF t`, taskID, now).
		Scan(&t.status, &t.token, &t.stepExecID, &t.attempts, &t.worker, &t.expired, &t.timedOut, &t.stepID)
	if err != nil {
		return nil, nil, err
	}
	if orig, ok := strings.CutSuffix(t.stepID, spec.CompensationSuffix); ok {
		t.compensates = orig
		t.step = x.wf.Step(orig)
	} else {
		t.step = x.wf.Step(t.stepID)
	}
	return x, t, nil
}
