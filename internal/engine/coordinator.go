package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// RegisterWorkflow stores a new immutable version. Re-registering a spec identical to the
// latest version returns that version instead of creating a new one.
func (e *Engine) RegisterWorkflow(ctx context.Context, w spec.Workflow) (int, error) {
	if err := w.Validate(); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	ns := namespaceOf(ctx)
	var version int
	err := e.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, scoped(ns, w.Name)); err != nil {
			return err
		}
		var same bool
		err := tx.QueryRow(ctx, `SELECT version, spec = $2 FROM workflow_definition WHERE name = $1 AND namespace = $3 ORDER BY version DESC LIMIT 1`,
			w.Name, w, ns).Scan(&version, &same)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if same {
			return nil
		}
		version++
		_, err = tx.Exec(ctx, `INSERT INTO workflow_definition (name, version, spec, namespace) VALUES ($1, $2, $3, $4)`, w.Name, version, w, ns)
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

	retryOf  string    // set by Retry: the run this one retries
	schedule *Schedule // set by startScheduled: what started it, for its NextAt
}

// StartExecution creates an execution and schedules its root steps in one transaction.
// With an IdempotencyKey, repeating the same request returns the original execution id.
func (e *Engine) StartExecution(ctx context.Context, r StartRequest) (string, error) {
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
	key := startKey(namespaceOf(ctx), r.IdempotencyKey)
	if r.retryOf != "" {
		key = retryKey(r.retryOf)
	}
	started := map[string]any{"workflow": r.Workflow}
	if r.schedule != nil {
		key, req = scheduleKey(namespaceOf(ctx), r.schedule), nil // one run per time, even if the schedule was edited in between
		started["schedule"] = r.schedule.Name
	}
	var created string
	id, err := e.once(ctx, key, req, e.newExecution(r.Workflow, r.Version, input, r.Timeout, r.retryOf), func(_ *txn, x *execution) error {
		created = x.id
		started["version"] = x.version
		x.event("WORKFLOW_STARTED", started)
		return nil
	})
	if err == nil && id == created { // not a repeat
		e.metrics.started.WithLabelValues(r.Workflow).Inc()
	}
	return id, err
}

// Retry starts a new execution of a run that ended without completing: the same workflow version,
// input and timeout, with retry_of naming the run. A run is retried at most once: retrying it again
// returns the first retry's id. ErrConflict while the run is still going, or if it completed.
func (e *Engine) Retry(ctx context.Context, id string) (string, error) {
	var name string
	var version int
	var status Status
	var input json.RawMessage
	var timeout float64
	err := e.pool.QueryRow(ctx, `
		SELECT def_name, def_version, status, input, coalesce(extract(epoch FROM deadline_at - created_at), 0)::float8
		FROM workflow_execution WHERE id = $1 AND namespace = $2`, id, namespaceOf(ctx)).Scan(&name, &version, &status, &input, &timeout)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	} else if err != nil {
		return "", err
	}
	switch status {
	case StatusRunning, StatusCompensating, StatusCompleted:
		return "", fmt.Errorf("%w: only a run that ended without completing can be retried; this one is %s", ErrConflict, status)
	}
	return e.StartExecution(ctx, StartRequest{Workflow: name, Version: version, Input: input,
		Timeout: time.Duration(timeout * float64(time.Second)), retryOf: id})
}

// advance starts or skips every pending step whose dependencies have all settled (completed or been
// skipped), and completes the workflow once every step has settled. Starting a step depends on its type: an activity becomes a READY
// task, a timer becomes a STEP timer row, and a signal-wait step waits, taking a buffered signal
// at once if one is there (which completes it, so advance goes round again for its dependents).
func (e *Engine) advance(ctx context.Context, tx *txn, x *execution) error {
	for {
		done, progressed := 0, false
		var signalWaits []*spec.Step
		for i := range x.wf.Steps {
			s := &x.wf.Steps[i]
			if settled(x.steps[s.ID]) {
				done++
				continue
			}
			if x.steps[s.ID] != "PENDING" {
				continue
			}
			ready := true
			for _, d := range s.DependsOn {
				ready = ready && settled(x.steps[d])
			}
			if !ready {
				continue
			}
			if run, err := shouldRun(ctx, tx, x, s); err != nil {
				return err
			} else if !run {
				skipStep(tx, x, s)
				progressed = true
				continue
			}
			switch s.Kind() {
			case spec.Activity:
				scheduleActivity(tx, x, s)
			case spec.Timer:
				waitStep(tx, x, s)
				queueStepTimer(tx, x, s, "STEP", s.DurationMS)
			case spec.SignalWait:
				waitStep(tx, x, s)
				if s.TimeoutMS > 0 { // an approval that expires: the step fails if no signal arrives in time
					queueStepTimer(tx, x, s, "SIGNAL_TIMEOUT", s.TimeoutMS)
				}
				signalWaits = append(signalWaits, s)
			}
		}
		for _, s := range signalWaits {
			ok, err := e.deliverSignal(ctx, tx, x, s)
			if err != nil {
				return err
			}
			progressed = progressed || ok
		}
		if progressed {
			continue // a step was skipped, or completed by a buffered signal; its dependents may be ready now
		}
		if done == len(x.wf.Steps) {
			complete(tx, x)
		}
		return nil
	}
}

func queueStepTimer(tx *txn, x *execution, s *spec.Step, kind string, ms int64) {
	tx.Queue(`
		INSERT INTO timer (execution_id, step_execution_id, kind, fire_at)
		SELECT $1, id, $3, coalesce($4::timestamptz, now()) + $5 * interval '1 millisecond'
		FROM step_execution WHERE execution_id = $1 AND step_id = $2`, x.id, s.ID, kind, x.now, ms)
}

// completeWaitingStep completes a timer or signal-wait step with output, cancelling its expiry timer if any.
func completeWaitingStep(tx *txn, x *execution, stepExecID int64, stepID string, output any, by string) {
	// execution_id is what the index is on
	tx.Queue(`UPDATE timer SET status = 'CANCELLED' WHERE execution_id = $1 AND step_execution_id = $2 AND status = 'PENDING'`, x.id, stepExecID)
	completeWaiting(tx, x, stepExecID, stepID, output, by)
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
	return e.transition(ctx, e.leasedTask(taskID, token), func(tx *txn, x *execution, t *taskRow) error {
		out := out
		if len(output) > BlobThreshold {
			out = putBlob(tx, x, output)
		}
		completeAttempt(tx, x, t, out)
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
	return e.transition(ctx, e.leasedTask(taskID, token), func(tx *txn, x *execution, t *taskRow) error {
		return failAttempt(ctx, tx, x, t, "FAILED", msg, nonRetryable, retryAfter)
	})
}

// Cancel stops a running execution. Leased tasks lose their lease; workers' late reports are rejected.
func (e *Engine) Cancel(ctx context.Context, execID string) error {
	return e.transition(ctx, e.existingExecution(execID), func(tx *txn, x *execution, _ *taskRow) error {
		return end(ctx, tx, x, StatusCancelled, "cancelled")
	})
}

// failAttempt ends the current attempt (FAILED, LEASE_EXPIRED or TIMED_OUT) and either requeues
// the task after a backoff (retryAfter, if positive) or fails the step and the workflow.
func failAttempt(ctx context.Context, tx *txn, x *execution, t *taskRow, result, msg string, nonRetryable bool, retryAfter time.Duration) error {
	policy := t.step.RetryPolicy()
	if !nonRetryable && t.attempts < policy.MaxAttempts {
		delay := policy.Backoff(t.attempts)
		if retryAfter > 0 {
			delay = retryAfter
		}
		requeue(tx, x, t, result, msg, delay)
		return nil
	}
	giveUp(tx, x, t, result, msg)
	if t.compensates != "" { // a compensation gave up: run the rest, then flag the execution
		compensationGaveUp(tx, x)
		return compensateNext(ctx, tx, x)
	}
	return end(ctx, tx, x, StatusFailed, fmt.Sprintf("step %s failed after %d attempt(s): %s", t.stepID, t.attempts, msg))
}
