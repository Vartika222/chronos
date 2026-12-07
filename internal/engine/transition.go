package engine

import (
	"context"
	"errors"
	"fmt"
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
//  2. reject the change if the execution is no longer RUNNING (ErrConflict), except that while it is
//     COMPENSATING its compensation tasks may still change;
//  3. run change, which writes its own status updates and history events;
//  4. advance: schedule steps whose dependencies are now complete, or complete the workflow;
//  5. commit, then wake idle pollers for the tasks made ready (after commit: ADR 0003).
//
// Callers never lock, advance or kick themselves.
func (e *Engine) transition(ctx context.Context, lock lockFn, change func(pgx.Tx, *execution, *taskRow) error) error {
	var x *execution
	now := e.now()
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		var t *taskRow
		var err error
		if x, t, err = lock(ctx, tx, now); err != nil {
			return err
		}
		x.now = now
		if x.status != "RUNNING" && (x.status != "COMPENSATING" || t == nil || t.compensates == "") {
			return fmt.Errorf("%w: execution is %s", ErrConflict, x.status)
		}
		if err := change(tx, x, t); err != nil {
			return err
		}
		if x.status != "RUNNING" {
			return nil // the change ended the workflow (or is compensating it); nothing left to schedule
		}
		return e.advance(ctx, tx, x)
	})
	if err == nil {
		e.kick(x.ready)
	}
	return err
}

// lockFn locks the rows a transition changes and returns the execution (and task, if any).
type lockFn func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error)

// newExecution creates a RUNNING execution of a workflow (version 0 = latest) with every step PENDING.
// A positive timeout sets its deadline and a DEADLINE timer that ends it as TIMED_OUT.
func (e *Engine) newExecution(workflow string, version int, input any, timeout time.Duration) lockFn {
	return func(ctx context.Context, tx pgx.Tx, now any) (*execution, *taskRow, error) {
		if version == 0 {
			if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM workflow_definition WHERE name = $1`, workflow).Scan(&version); err != nil {
				return nil, nil, err
			}
		}
		wf, err := e.workflow(ctx, tx, workflow, version)
		if err != nil {
			return nil, nil, err
		}
		x := &execution{status: "RUNNING", version: version, wf: wf}
		var deadline *time.Time
		if err := tx.QueryRow(ctx, `
			INSERT INTO workflow_execution (def_name, def_version, status, input, created_at, updated_at, deadline_at)
			SELECT $1, $2, 'RUNNING', $3, n, n, CASE WHEN $5::float8 > 0 THEN n + make_interval(secs => $5) END
			FROM (SELECT coalesce($4::timestamptz, now()) AS n) t
			RETURNING id, deadline_at`,
			workflow, version, input, now, timeout.Seconds()).Scan(&x.id, &deadline); err != nil {
			return nil, nil, err
		}
		if deadline != nil {
			if _, err := tx.Exec(ctx, `INSERT INTO timer (execution_id, kind, fire_at) VALUES ($1, 'DEADLINE', $2)`, x.id, *deadline); err != nil {
				return nil, nil, err
			}
		}
		stepIDs := make([]string, len(wf.Steps))
		for i, s := range wf.Steps {
			stepIDs[i] = s.ID
		}
		_, err = tx.Exec(ctx, `INSERT INTO step_execution (execution_id, step_id, status) SELECT $1, unnest($2::text[]), 'PENDING'`, x.id, stepIDs)
		return x, nil, err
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
	status  string
	version int
	wf      *spec.Workflow
	ready   map[string]int // tasks made ready in this transaction, per queue; kicked after commit
	now     any            // the transition's time as a SQL parameter (nil = Postgres now())
}

// lockExecution takes the row lock that serialises every transition of one execution.
func (e *Engine) lockExecution(ctx context.Context, tx pgx.Tx, id string) (*execution, error) {
	x := &execution{id: id}
	var name string
	err := tx.QueryRow(ctx, `SELECT status, def_name, def_version FROM workflow_execution WHERE id = $1 FOR UPDATE`, id).
		Scan(&x.status, &name, &x.version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	x.wf, err = e.workflow(ctx, tx, name, x.version)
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
