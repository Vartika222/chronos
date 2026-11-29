package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// RegisterWorkflow stores a new immutable version. Re-registering a spec identical to the
// latest version returns that version instead of creating a new one.
func (e *Engine) RegisterWorkflow(ctx context.Context, w spec.Workflow) (int, error) {
	if err := w.Validate(); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var version int
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, w.Name); err != nil {
			return err
		}
		var same bool
		err := tx.QueryRow(ctx, `SELECT version, spec = $2 FROM workflow_definition WHERE name = $1 ORDER BY version DESC LIMIT 1`,
			w.Name, w).Scan(&version, &same)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if same {
			return nil
		}
		version++
		_, err = tx.Exec(ctx, `INSERT INTO workflow_definition (name, version, spec) VALUES ($1, $2, $3)`, w.Name, version, w)
		return err
	})
	return version, err
}

type StartRequest struct {
	Workflow       string
	Version        int // 0 = latest
	Input          json.RawMessage
	IdempotencyKey string
}

// StartExecution creates an execution and schedules its root steps in one transaction.
// With an IdempotencyKey, repeating the same request returns the original execution id.
func (e *Engine) StartExecution(ctx context.Context, r StartRequest) (string, error) {
	id, err := e.start(ctx, r)
	if isUniqueViolation(err, "idempotency_record_pkey") {
		id, err = e.start(ctx, r) // a concurrent duplicate committed first; this run finds its record
	}
	return id, err
}

func (e *Engine) start(ctx context.Context, r StartRequest) (string, error) {
	var input any
	if len(r.Input) > 0 {
		if !json.Valid(r.Input) {
			return "", fmt.Errorf("%w: input is not valid JSON", ErrInvalid)
		}
		input = r.Input
	}
	h := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d\x00%s", r.Workflow, r.Version, r.Input))
	reqHash := hex.EncodeToString(h[:])

	var id string
	var ready map[string]int
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		if r.IdempotencyKey != "" {
			var prevHash string
			var resp struct {
				ID string `json:"id"`
			}
			err := tx.QueryRow(ctx, `SELECT request_hash, response FROM idempotency_record WHERE key = $1`, r.IdempotencyKey).Scan(&prevHash, &resp)
			if err == nil {
				if prevHash != reqHash {
					return fmt.Errorf("%w: idempotency key reused with a different request", ErrConflict)
				}
				id = resp.ID
				return nil
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		version := r.Version
		if version == 0 {
			if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM workflow_definition WHERE name = $1`, r.Workflow).Scan(&version); err != nil {
				return err
			}
		}
		wf, err := e.workflow(ctx, tx, r.Workflow, version)
		if err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO workflow_execution (def_name, def_version, status, input) VALUES ($1, $2, 'RUNNING', $3) RETURNING id`,
			r.Workflow, version, input).Scan(&id); err != nil {
			return err
		}
		stepIDs := make([]string, len(wf.Steps))
		for i, s := range wf.Steps {
			stepIDs[i] = s.ID
		}
		if _, err := tx.Exec(ctx, `INSERT INTO step_execution (execution_id, step_id, status) SELECT $1, unnest($2::text[]), 'PENDING'`, id, stepIDs); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, id, "WORKFLOW_STARTED", map[string]any{"workflow": r.Workflow, "version": version}); err != nil {
			return err
		}
		x := &execution{id: id, status: "RUNNING", wf: wf}
		if err := e.advance(ctx, tx, x); err != nil {
			return err
		}
		ready = x.ready
		if r.IdempotencyKey != "" {
			_, err = tx.Exec(ctx, `INSERT INTO idempotency_record (key, request_hash, response) VALUES ($1, $2, $3)`,
				r.IdempotencyKey, reqHash, map[string]string{"id": id})
		}
		return err
	})
	if err == nil {
		e.kick(ready)
	}
	return id, err
}

// advance schedules every pending step whose dependencies have all completed,
// and completes the workflow once every step has.
func (e *Engine) advance(ctx context.Context, tx pgx.Tx, x *execution) error {
	rows, err := tx.Query(ctx, `SELECT step_id, status FROM step_execution WHERE execution_id = $1`, x.id)
	if err != nil {
		return err
	}
	status := map[string]string{}
	var stepID, st string
	if _, err := pgx.ForEachRow(rows, []any{&stepID, &st}, func() error { status[stepID] = st; return nil }); err != nil {
		return err
	}

	done := 0
	b := &pgx.Batch{} // all scheduling writes go in one round trip
	for _, s := range x.wf.Steps {
		if status[s.ID] == "COMPLETED" {
			done++
			continue
		}
		if status[s.ID] != "PENDING" {
			continue
		}
		ready := true
		for _, d := range s.DependsOn {
			ready = ready && status[d] == "COMPLETED"
		}
		if !ready {
			continue
		}
		b.Queue(`
			WITH s AS (UPDATE step_execution SET status = 'SCHEDULED' WHERE execution_id = $1 AND step_id = $2 RETURNING id)
			INSERT INTO task (step_execution_id, execution_id, queue, priority, status) SELECT id, $1, $3, $4, 'READY' FROM s`,
			x.id, s.ID, s.Queue, s.Priority)
		b.Queue(appendEventSQL, x.id, "STEP_SCHEDULED", map[string]any{"step_id": s.ID, "queue": s.Queue})
		if x.ready == nil {
			x.ready = map[string]int{}
		}
		x.ready[s.Queue]++
	}
	if b.Len() > 0 {
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return err
		}
	}
	if done < len(x.wf.Steps) {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workflow_execution SET status = 'COMPLETED',
			output = (SELECT jsonb_object_agg(step_id, output) FROM step_execution WHERE execution_id = $1)
		WHERE id = $1`, x.id); err != nil {
		return err
	}
	return appendEvent(ctx, tx, x.id, "WORKFLOW_COMPLETED", nil)
}

// CompleteTask records a successful attempt. It fails with ErrStaleToken if the caller no longer holds the lease.
func (e *Engine) CompleteTask(ctx context.Context, taskID, token int64, output json.RawMessage) error {
	var out any
	if len(output) > 0 {
		if !json.Valid(output) {
			return fmt.Errorf("%w: output is not valid JSON", ErrInvalid)
		}
		out = output
	}
	return e.withLease(ctx, taskID, token, func(tx pgx.Tx, x *execution, t *taskRow) error {
		// One round trip for the four writes; still inside the transaction, so still all-or-nothing.
		b := &pgx.Batch{}
		b.Queue(`UPDATE task SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL WHERE id = $1`, t.id)
		b.Queue(endAttemptSQL, t.id, t.attempts, "COMPLETED", "")
		b.Queue(`UPDATE step_execution SET status = 'COMPLETED', output = $2, attempt = $3, error = NULL WHERE id = $1`, t.stepExecID, out, t.attempts)
		b.Queue(appendEventSQL, x.id, "STEP_COMPLETED", map[string]any{"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker})
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return err
		}
		return e.advance(ctx, tx, x)
	})
}

// FailTask records a failed attempt and retries it per the step's policy, unless nonRetryable.
func (e *Engine) FailTask(ctx context.Context, taskID, token int64, msg string, nonRetryable bool) error {
	return e.withLease(ctx, taskID, token, func(tx pgx.Tx, x *execution, t *taskRow) error {
		return e.failAttempt(ctx, tx, x, t, "FAILED", msg, nonRetryable)
	})
}

// Cancel stops a running execution. Leased tasks lose their lease; workers' late reports are rejected.
func (e *Engine) Cancel(ctx context.Context, execID string) error {
	return e.inTx(ctx, func(tx pgx.Tx) error {
		x, err := e.lockExecution(ctx, tx, execID)
		if err != nil {
			return err
		}
		if x.status != "RUNNING" {
			return fmt.Errorf("%w: execution is %s", ErrConflict, x.status)
		}
		return endWorkflow(ctx, tx, x, "CANCELLED", "cancelled")
	})
}

type taskRow struct {
	id, token, stepExecID int64
	status, stepID        string
	worker                string
	attempts              int
	expired               bool
	step                  *spec.Step
}

// lockTask locks a task's execution, then the task (see lock order in engine.go).
func (e *Engine) lockTask(ctx context.Context, tx pgx.Tx, taskID int64) (*execution, *taskRow, error) {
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
		       coalesce(t.lease_expires_at < now(), false), s.step_id
		FROM task t JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.id = $1 FOR UPDATE OF t`, taskID).
		Scan(&t.status, &t.token, &t.stepExecID, &t.attempts, &t.worker, &t.expired, &t.stepID)
	if err != nil {
		return nil, nil, err
	}
	t.step = x.wf.Step(t.stepID)
	return x, t, nil
}

// withLease runs fn only if the caller's fencing token still holds the task's lease.
func (e *Engine) withLease(ctx context.Context, taskID, token int64, fn func(pgx.Tx, *execution, *taskRow) error) error {
	var x *execution
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		var t *taskRow
		var err error
		if x, t, err = e.lockTask(ctx, tx, taskID); err != nil {
			return err
		}
		if t.status != "LEASED" || t.token != token {
			return ErrStaleToken
		}
		return fn(tx, x, t)
	})
	if err == nil {
		e.kick(x.ready)
	}
	return err
}

const endAttemptSQL = `UPDATE attempt SET ended_at = now(), result = $3, error = nullif($4, '') WHERE task_id = $1 AND attempt_no = $2`

func endAttempt(ctx context.Context, tx pgx.Tx, t *taskRow, result, msg string) error {
	_, err := tx.Exec(ctx, endAttemptSQL, t.id, t.attempts, result, msg)
	return err
}

// failAttempt ends the current attempt (FAILED or LEASE_EXPIRED) and either requeues the task
// after a backoff or fails the step and the workflow.
func (e *Engine) failAttempt(ctx context.Context, tx pgx.Tx, x *execution, t *taskRow, result, msg string, nonRetryable bool) error {
	if err := endAttempt(ctx, tx, t, result, msg); err != nil {
		return err
	}
	policy := t.step.RetryPolicy()
	evt := map[string]any{"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker, "error": msg}
	evtType := "ATTEMPT_FAILED"
	if result == "LEASE_EXPIRED" {
		evtType = "LEASE_EXPIRED"
	}

	if !nonRetryable && t.attempts < policy.MaxAttempts {
		delay := policy.Backoff(t.attempts)
		evt["retry_in_ms"] = delay.Milliseconds()
		if _, err := tx.Exec(ctx, `
			UPDATE task SET status = 'READY', lease_owner = NULL, lease_expires_at = NULL,
				fencing_token = fencing_token + 1, available_at = now() + make_interval(secs => $2)
			WHERE id = $1`, t.id, delay.Seconds()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE step_execution SET attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg); err != nil {
			return err
		}
		if delay == 0 {
			x.ready = map[string]int{t.step.Queue: 1} // a delayed retry is found by PollRecheck instead
		}
		return appendEvent(ctx, tx, x.id, evtType, evt)
	}

	if _, err := tx.Exec(ctx, `UPDATE task SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1 WHERE id = $1`, t.id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE step_execution SET status = 'FAILED', attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x.id, evtType, evt); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x.id, "STEP_FAILED", map[string]any{"step_id": t.stepID, "attempts": t.attempts}); err != nil {
		return err
	}
	return endWorkflow(ctx, tx, x, "FAILED", fmt.Sprintf("step %s failed after %d attempt(s): %s", t.stepID, t.attempts, msg))
}

// endWorkflow moves a running execution to a terminal status and revokes all its outstanding work.
func endWorkflow(ctx context.Context, tx pgx.Tx, x *execution, status, msg string) error {
	stmts := []string{
		`UPDATE workflow_execution SET status = $2, error = $3 WHERE id = $1`,
		`UPDATE attempt a SET ended_at = now(), result = 'CANCELLED' FROM task t
		 WHERE a.task_id = t.id AND t.execution_id = $1 AND a.ended_at IS NULL`,
		`UPDATE task SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1
		 WHERE execution_id = $1 AND status IN ('READY', 'LEASED')`,
		`UPDATE step_execution SET status = 'CANCELLED' WHERE execution_id = $1 AND status IN ('PENDING', 'SCHEDULED')`,
	}
	for i, q := range stmts {
		args := []any{x.id}
		if i == 0 {
			args = append(args, status, msg)
		}
		if _, err := tx.Exec(ctx, q, args...); err != nil {
			return err
		}
	}
	return appendEvent(ctx, tx, x.id, "WORKFLOW_"+status, map[string]any{"reason": msg})
}

func isUniqueViolation(err error, constraint string) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505" && pg.ConstraintName == constraint
}
