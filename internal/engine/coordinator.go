package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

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
	Timeout        time.Duration // > 0: the execution ends as TIMED_OUT if still running after this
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
	if r.Timeout < 0 {
		return "", fmt.Errorf("%w: timeout must not be negative", ErrInvalid)
	}
	req := fmt.Appendf(nil, "%s\x00%d\x00%s", r.Workflow, r.Version, r.Input)
	if r.Timeout > 0 {
		req = fmt.Appendf(req, "\x00%d", r.Timeout) // only when set, so hashes of earlier requests still match
	}
	h := sha256.Sum256(req)
	reqHash := hex.EncodeToString(h[:])

	if r.IdempotencyKey != "" {
		var prevHash string
		var resp struct {
			ID string `json:"id"`
		}
		err := e.pool.QueryRow(ctx, `SELECT request_hash, response FROM idempotency_record WHERE key = $1`, r.IdempotencyKey).Scan(&prevHash, &resp)
		if err == nil {
			if prevHash != reqHash {
				return "", fmt.Errorf("%w: idempotency key reused with a different request", ErrConflict)
			}
			return resp.ID, nil
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
	}

	var id string
	err := e.transition(ctx, e.newExecution(r.Workflow, r.Version, input, r.Timeout), func(tx pgx.Tx, x *execution, _ *taskRow) error {
		id = x.id
		if err := appendEvent(ctx, tx, x, "WORKFLOW_STARTED", map[string]any{"workflow": r.Workflow, "version": x.version}); err != nil {
			return err
		}
		if r.IdempotencyKey == "" {
			return nil
		}
		// A concurrent duplicate that commits first makes this insert fail; StartExecution retries and finds it.
		_, err := tx.Exec(ctx, `INSERT INTO idempotency_record (key, request_hash, response) VALUES ($1, $2, $3)`,
			r.IdempotencyKey, reqHash, map[string]string{"id": id})
		return err
	})
	return id, err
}

// advance starts every pending step whose dependencies have all completed, and completes the
// workflow once every step has. Starting a step depends on its type: an activity becomes a READY
// task, a timer becomes a STEP timer row, and a signal-wait step waits, taking a buffered signal
// at once if one is there (which completes it, so advance goes round again for its dependents).
func (e *Engine) advance(ctx context.Context, tx pgx.Tx, x *execution) error {
	for {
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
		var signalWaits []*spec.Step
		b := &pgx.Batch{} // all scheduling writes go in one round trip
		for i := range x.wf.Steps {
			s := &x.wf.Steps[i]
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
			switch s.Kind() {
			case spec.Activity:
				b.Queue(`
					WITH s AS (UPDATE step_execution SET status = 'SCHEDULED' WHERE execution_id = $1 AND step_id = $2 RETURNING id)
					INSERT INTO task (step_execution_id, execution_id, queue, priority, timeout_ms, status, available_at, provider)
					SELECT id, $1, $3, $4, $5, 'READY', coalesce($6::timestamptz, clock_timestamp()), nullif($7, '') FROM s`, // statement time, not transaction start: closer to when it becomes claimable
					x.id, s.ID, s.Queue, s.Priority, s.TimeoutMS, x.now, s.Provider)
				b.Queue(appendEventSQL, x.id, "STEP_SCHEDULED", map[string]any{"step_id": s.ID, "queue": s.Queue}, x.now)
				if x.ready == nil {
					x.ready = map[string]int{}
				}
				x.ready[s.Queue]++
			case spec.Timer:
				b.Queue(`
					WITH s AS (UPDATE step_execution SET status = 'WAITING' WHERE execution_id = $1 AND step_id = $2 RETURNING id)
					INSERT INTO timer (execution_id, step_execution_id, kind, fire_at)
					SELECT $1, id, 'STEP', coalesce($3::timestamptz, now()) + make_interval(secs => $4::float8) FROM s`,
					x.id, s.ID, x.now, float64(s.DurationMS)/1000)
				b.Queue(appendEventSQL, x.id, "STEP_WAITING", map[string]any{"step_id": s.ID, "timer_ms": s.DurationMS}, x.now)
			case spec.SignalWait:
				b.Queue(`UPDATE step_execution SET status = 'WAITING' WHERE execution_id = $1 AND step_id = $2`, x.id, s.ID)
				if s.TimeoutMS > 0 { // an approval that expires: the step fails if no signal arrives in time
					b.Queue(`
						INSERT INTO timer (execution_id, step_execution_id, kind, fire_at)
						SELECT $1, id, 'SIGNAL_TIMEOUT', coalesce($3::timestamptz, now()) + $4 * interval '1 millisecond'
						FROM step_execution WHERE execution_id = $1 AND step_id = $2`, x.id, s.ID, x.now, s.TimeoutMS)
				}
				b.Queue(appendEventSQL, x.id, "STEP_WAITING", map[string]any{"step_id": s.ID, "signal": s.Signal, "timeout_ms": s.TimeoutMS}, x.now)
				signalWaits = append(signalWaits, s)
			}
		}
		if b.Len() > 0 {
			if err := tx.SendBatch(ctx, b).Close(); err != nil {
				return err
			}
		}
		progressed := false
		for _, s := range signalWaits {
			ok, err := e.deliverSignal(ctx, tx, x, s)
			if err != nil {
				return err
			}
			progressed = progressed || ok
		}
		if progressed {
			continue // a buffered signal completed a step; its dependents may be ready now
		}
		if done < len(x.wf.Steps) {
			return nil
		}
		break
	}
	return complete(ctx, tx, x)
}

// completeWaitingStep completes a timer or signal-wait step with output, cancelling its expiry timer if any.
func completeWaitingStep(ctx context.Context, tx pgx.Tx, x *execution, stepExecID int64, stepID string, output any, by string) error {
	b := &pgx.Batch{}
	b.Queue(`UPDATE step_execution SET status = 'COMPLETED', output = $2 WHERE id = $1 AND status = 'WAITING'`, stepExecID, output)
	b.Queue(`UPDATE timer SET status = 'CANCELLED' WHERE step_execution_id = $1 AND status = 'PENDING'`, stepExecID)
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return err
	}
	return appendEvent(ctx, tx, x, "STEP_COMPLETED", map[string]any{"step_id": stepID, "by": by})
}

// CompleteTask records a successful attempt; an output over BlobThreshold is stored as a blob and
// referenced (blob.go). It fails with ErrStaleToken if the caller no longer holds the lease.
func (e *Engine) CompleteTask(ctx context.Context, taskID, token int64, output json.RawMessage) error {
	var out any
	if len(output) > 0 {
		if !json.Valid(output) {
			return fmt.Errorf("%w: output is not valid JSON", ErrInvalid)
		}
		out = output
	}
	return e.transition(ctx, e.leasedTask(taskID, token), func(tx pgx.Tx, x *execution, t *taskRow) error {
		out := out
		if len(output) > BlobThreshold {
			ref, err := putBlob(ctx, tx, x, output)
			if err != nil {
				return err
			}
			out = ref
		}
		// One round trip for the four writes; still inside the transaction, so still all-or-nothing.
		b := &pgx.Batch{}
		b.Queue(`UPDATE task SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL WHERE id = $1`, t.id)
		b.Queue(endAttemptSQL, t.id, t.attempts, "COMPLETED", "", x.now)
		b.Queue(`UPDATE step_execution SET status = 'COMPLETED', output = $2, attempt = $3, error = NULL WHERE id = $1`, t.stepExecID, out, t.attempts)
		b.Queue(appendEventSQL, x.id, "STEP_COMPLETED", map[string]any{"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker}, x.now)
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return err
		}
		if t.compensates != "" {
			return compensateNext(ctx, tx, x)
		}
		return nil
	})
}

// MaxRetryAfter caps a worker's requested retry delay, so a bad value can't park a step for good.
const MaxRetryAfter = time.Hour

// FailTask records a failed attempt and retries it per the step's policy, unless nonRetryable.
// A positive retryAfter (a provider's 429 Retry-After) replaces the policy's backoff for this retry;
// the attempt still counts toward max_attempts.
func (e *Engine) FailTask(ctx context.Context, taskID, token int64, msg string, nonRetryable bool, retryAfter time.Duration) error {
	if retryAfter < 0 || retryAfter > MaxRetryAfter {
		return fmt.Errorf("%w: retry_after must be between 0 and %v", ErrInvalid, MaxRetryAfter)
	}
	return e.transition(ctx, e.leasedTask(taskID, token), func(tx pgx.Tx, x *execution, t *taskRow) error {
		return e.failAttempt(ctx, tx, x, t, "FAILED", msg, nonRetryable, retryAfter)
	})
}

// Cancel stops a running execution. Leased tasks lose their lease; workers' late reports are rejected.
func (e *Engine) Cancel(ctx context.Context, execID string) error {
	return e.transition(ctx, e.existingExecution(execID), func(tx pgx.Tx, x *execution, _ *taskRow) error {
		return end(ctx, tx, x, StatusCancelled, "cancelled")
	})
}

// endAttemptSQL takes (task id, attempt no, result, error, now).
const endAttemptSQL = `UPDATE attempt SET ended_at = coalesce($5::timestamptz, now()), result = $3, error = nullif($4, '') WHERE task_id = $1 AND attempt_no = $2`

func endAttempt(ctx context.Context, tx pgx.Tx, x *execution, t *taskRow, result, msg string) error {
	_, err := tx.Exec(ctx, endAttemptSQL, t.id, t.attempts, result, msg, x.now)
	return err
}

// failAttempt ends the current attempt (FAILED, LEASE_EXPIRED or TIMED_OUT) and either requeues
// the task after a backoff (retryAfter, if positive) or fails the step and the workflow.
func (e *Engine) failAttempt(ctx context.Context, tx pgx.Tx, x *execution, t *taskRow, result, msg string, nonRetryable bool, retryAfter time.Duration) error {
	if err := endAttempt(ctx, tx, x, t, result, msg); err != nil {
		return err
	}
	policy := t.step.RetryPolicy()
	evt := map[string]any{"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker, "error": msg}
	evtType := map[string]string{"FAILED": "ATTEMPT_FAILED", "LEASE_EXPIRED": "LEASE_EXPIRED", "TIMED_OUT": "ATTEMPT_TIMED_OUT"}[result]

	if !nonRetryable && t.attempts < policy.MaxAttempts {
		delay := policy.Backoff(t.attempts)
		if retryAfter > 0 {
			delay = retryAfter
		}
		evt["retry_in_ms"] = delay.Milliseconds()
		if _, err := tx.Exec(ctx, `
			UPDATE task SET status = 'READY', lease_owner = NULL, lease_expires_at = NULL,
				fencing_token = fencing_token + 1, attempt_deadline = NULL,
				available_at = coalesce($3::timestamptz, now()) + make_interval(secs => $2)
			WHERE id = $1`, t.id, delay.Seconds(), x.now); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE step_execution SET attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg); err != nil {
			return err
		}
		if delay == 0 {
			x.ready = map[string]int{t.step.Queue: 1} // a delayed retry is found by PollRecheck instead
		}
		return appendEvent(ctx, tx, x, evtType, evt)
	}

	if _, err := tx.Exec(ctx, `UPDATE task SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1 WHERE id = $1`, t.id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE step_execution SET status = 'FAILED', attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x, evtType, evt); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x, "STEP_FAILED", map[string]any{"step_id": t.stepID, "attempts": t.attempts}); err != nil {
		return err
	}
	if t.compensates != "" { // a compensation gave up: run the rest, then flag the execution
		if err := compensationGaveUp(ctx, tx, x); err != nil {
			return err
		}
		return compensateNext(ctx, tx, x)
	}
	return end(ctx, tx, x, StatusFailed, fmt.Sprintf("step %s failed after %d attempt(s): %s", t.stepID, t.attempts, msg))
}

func isUniqueViolation(err error, constraint string) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505" && pg.ConstraintName == constraint
}
