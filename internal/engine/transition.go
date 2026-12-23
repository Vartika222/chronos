package engine

import (
	"context"
	"strings"
	"time"

	"chronos/spec"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// A Transition is the only way to change an execution's state. It runs in one transaction, at one
// time (x.now, from Engine.Clock; nil = Postgres now()):
//
//  1. lock what is being changed, execution row first, then task, timer or signal rows (the lock order in engine.go);
//     a leasedTask lock also checks the caller's fencing token (ErrStaleToken);
//  2. reject the change unless the Execution lifecycle allows it (mayChange, lifecycle.go): ErrConflict;
//  3. run change, which queues its own status updates and history events (txn.go);
//  4. advance: schedule steps whose dependencies are now complete, or complete the workflow;
//  5. send the queued writes with the commit, then wake idle pollers for the tasks made ready (after commit: ADR 0003) and record
//     metrics and trace spans for what ended (observe.go).
//
// Callers never lock, advance or kick themselves.
func (e *Engine) transition(ctx context.Context, lock lockFn, change func(*txn, *execution, *taskRow) error) error {
	var x *execution
	var before Status
	now := e.now()
	err := e.inTxn(ctx, func(tx *txn) error {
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
		if x.status == StatusRunning { // otherwise the change ended the workflow (or is compensating it)
			if err := e.advance(ctx, tx, x); err != nil {
				return err
			}
		}
		writeEvents(tx, x)
		return nil
	})
	if err == nil {
		e.kick(x.ready)
		e.observe(ctx, x, before)
	}
	return err
}

// lockFn locks the rows a transition changes and returns the execution (and task, if any).
type lockFn func(ctx context.Context, tx *txn, now any) (*execution, *taskRow, error)

// newExecution creates a RUNNING execution of a workflow (version 0 = latest) with every step PENDING.
// A positive timeout sets its deadline and a DEADLINE timer that ends it as TIMED_OUT. retryOf, if set,
// names the run it retries.
func (e *Engine) newExecution(workflow string, version int, input any, timeout time.Duration, retryOf string) lockFn {
	return func(ctx context.Context, tx *txn, now any) (*execution, *taskRow, error) {
		ns := namespaceOf(ctx)
		if version == 0 {
			tx.queueRow(nil, []any{&version}, `SELECT coalesce(max(version), 0) FROM workflow_definition WHERE name = $1 AND namespace = $2`, workflow, ns)
		}
		// Locks the tenant's row until commit, so concurrent starts can't both take its last slot; a tenant without a quota takes no lock.
		var limited bool
		var quota int
		tx.queueRow(&limited, []any{&quota}, `SELECT max_open_runs FROM tenant WHERE namespace = $1 AND max_open_runs IS NOT NULL FOR UPDATE`, ns)
		if err := tx.flush(ctx); err != nil {
			return nil, nil, err
		}
		wf, err := e.workflow(ctx, tx.conn, ns, workflow, version)
		if err != nil {
			return nil, nil, err
		}
		if limited {
			if err := checkQuota(ctx, tx, ns, quota); err != nil {
				return nil, nil, err
			}
		}
		x := &execution{id: newID(), ns: ns, status: StatusRunning, version: version, wf: wf}
		tx.Queue(`
			INSERT INTO workflow_execution (id, def_name, def_version, status, input, created_at, updated_at, deadline_at, retry_of, namespace)
			SELECT $1, $2, $3, 'RUNNING', $4, n, n, CASE WHEN $6::float8 > 0 THEN n + make_interval(secs => $6) END, nullif($7, '')::uuid, $8
			FROM (SELECT coalesce($5::timestamptz, now()) AS n) t`,
			x.id, workflow, version, input, now, timeout.Seconds(), retryOf, ns)
		if timeout > 0 {
			tx.Queue(`INSERT INTO timer (execution_id, kind, fire_at) SELECT id, 'DEADLINE', deadline_at FROM workflow_execution WHERE id = $1`, x.id)
		}
		createSteps(tx, x)
		return x, nil, nil
	}
}

// newID is a version 7 UUID: it starts with the time, so new rows sit together at the end of every index.
// Random ids spread each run's writes over the whole of indexes too big for memory.
func newID() string { return uuid.Must(uuid.NewV7()).String() }

// existingExecution locks an execution by id.
func (e *Engine) existingExecution(id string) lockFn {
	return func(ctx context.Context, tx *txn, _ any) (*execution, *taskRow, error) {
		x, err := e.lockExecution(ctx, tx, id)
		return x, nil, err
	}
}

// leasedTask locks a task the caller holds the lease on: ErrStaleToken unless it is still
// LEASED under token (ADR 0002), so a zombie worker's late report changes nothing.
func (e *Engine) leasedTask(id, token int64) lockFn {
	return func(ctx context.Context, tx *txn, now any) (*execution, *taskRow, error) {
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
	return func(ctx context.Context, tx *txn, now any) (*execution, *taskRow, error) {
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
	steps   map[string]string // each step's status, as of the writes queued so far (steps.go)
	events  struct {          // history to write at the end (txn.go)
		types []string
		data  []*string
	}
	ready map[string]int // tasks made ready in this transaction, per queue; kicked after commit
	ended []endedAttempt // attempts ended in this transaction; observed after commit
	now   any            // the transition's time as a SQL parameter (nil = Postgres now())
}

// lockExecution takes the row lock that serialises every transition of one execution. An execution
// outside the caller's namespace is ErrNotFound: this one check covers every change to an existing run.
// Only here does everyNamespace count.
func (e *Engine) lockExecution(ctx context.Context, tx *txn, id string) (*execution, error) {
	x, load := queueLock(ctx, tx, `$1`, id)
	if err := tx.flush(ctx); err != nil {
		return nil, err
	}
	return x, load(e)
}

// queueLock queues the execution's lock and the read of its steps, which must come after it; which is SQL for the
// execution's id, from arg. Once sent, load finishes the execution, or says why there is none.
func queueLock(ctx context.Context, tx *txn, which string, arg any) (x *execution, load func(*Engine) error) {
	x = &execution{steps: map[string]string{}}
	var name string
	var found bool
	a, _ := ctx.Value(namespaceKey{}).(access)
	tx.queueRow(&found, []any{&x.id, &x.ns, &x.status, &name, &x.version}, `SELECT id, namespace, status, def_name, def_version FROM workflow_execution
		WHERE id = `+which+` AND ($2 OR namespace = $3) FOR UPDATE`, arg, a.every, namespaceOf(ctx))
	tx.Queue(`SELECT step_id, status FROM step_execution WHERE execution_id = `+which, arg).Query(func(rows pgx.Rows) error {
		var id, status string
		_, err := pgx.ForEachRow(rows, []any{&id, &status}, func() error { x.steps[id] = status; return nil })
		return err
	})
	return x, func(e *Engine) (err error) {
		if !found {
			return ErrNotFound
		}
		x.wf, err = e.workflow(ctx, tx.conn, x.ns, name, x.version)
		return err
	}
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
func (e *Engine) lockTask(ctx context.Context, tx *txn, taskID int64, now any) (*execution, *taskRow, error) {
	x, load := queueLock(ctx, tx, `(SELECT execution_id FROM task WHERE id = $1)`, taskID)
	t := &taskRow{id: taskID}
	var found bool
	tx.queueRow(&found, []any{&t.status, &t.token, &t.stepExecID, &t.attempts, &t.worker, &t.expired, &t.timedOut, &t.stepID}, `
		SELECT t.status, t.fencing_token, t.step_execution_id, t.attempts, coalesce(t.lease_owner, ''),
		       coalesce(t.lease_expires_at < coalesce($2::timestamptz, now()), false),
		       coalesce(t.attempt_deadline < coalesce($2::timestamptz, now()), false), s.step_id
		FROM task t JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.id = $1 FOR UPDATE OF t`, taskID, now)
	if err := tx.flush(ctx); err != nil {
		return nil, nil, err
	}
	if err := load(e); err != nil {
		return nil, nil, err
	}
	if !found { // archived between the two statements
		return nil, nil, ErrNotFound
	}
	if orig, ok := strings.CutSuffix(t.stepID, spec.CompensationSuffix); ok {
		t.compensates = orig
		t.step = x.wf.Step(orig)
	} else {
		t.step = x.wf.Step(t.stepID)
	}
	return x, t, nil
}
