package engine

import (
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// Step lifecycle: the only code that writes step_execution, task and attempt rows inside a
// Transition. Each function queues one move (its status writes and its history event) onto the
// caller's batch and never reads, so a transition sends all its writes in one round trip; callers
// that read afterwards (nextCompensation) send the batch first. Rules kept here:
//   - every move out of LEASED bumps the task's fencing token, so a stale worker's token never matches;
//   - every task that becomes claimable now is counted in x.ready, which the transition kicks after commit.
//
// The claim and heartbeat (dispatcher.go) run outside Transitions and are not part of it.

// createSteps adds every step of x's workflow as PENDING (at start).
func createSteps(b *pgx.Batch, x *execution) {
	ids := make([]string, len(x.wf.Steps))
	for i, s := range x.wf.Steps {
		ids[i] = s.ID
	}
	b.Queue(`INSERT INTO step_execution (execution_id, step_id, status) SELECT $1, unnest($2::text[]), 'PENDING'`, x.id, ids)
}

// scheduleActivity moves a PENDING activity step to SCHEDULED with a READY task on its queue.
func scheduleActivity(b *pgx.Batch, x *execution, s *spec.Step) {
	b.Queue(`
		WITH s AS (UPDATE step_execution SET status = 'SCHEDULED' WHERE execution_id = $1 AND step_id = $2 RETURNING id)
		`+insertTaskSQL, x.id, s.ID, scoped(x.ns, s.Queue), s.Priority, s.TimeoutMS, x.now, s.Provider)
	b.Queue(appendEventSQL, x.id, "STEP_SCHEDULED", map[string]any{"step_id": s.ID, "queue": s.Queue}, x.now)
	markReady(x, s.Queue)
}

// scheduleCompensation adds s's compensation as a SCHEDULED step with a READY task on s's queue.
func scheduleCompensation(b *pgx.Batch, x *execution, s *spec.Step) {
	b.Queue(`
		WITH s AS (INSERT INTO step_execution (execution_id, step_id, status) VALUES ($1, $2, 'SCHEDULED') RETURNING id)
		`+insertTaskSQL, x.id, s.ID+spec.CompensationSuffix, scoped(x.ns, s.Queue), s.Priority, s.TimeoutMS, x.now, s.Provider)
	b.Queue(appendEventSQL, x.id, "COMPENSATION_SCHEDULED", map[string]any{"step_id": s.ID, "activity": s.Compensate}, x.now)
	markReady(x, s.Queue)
}

// insertTaskSQL follows a CTE `s` yielding the step_execution id; it takes
// (execution id, -, queue, priority, timeout_ms, now, provider). available_at uses statement
// time, not transaction start: closer to when the task becomes claimable.
const insertTaskSQL = `INSERT INTO task (step_execution_id, execution_id, queue, priority, timeout_ms, status, available_at, provider)
		SELECT id, $1, $3, $4, $5, 'READY', coalesce($6::timestamptz, clock_timestamp()), nullif($7, '') FROM s`

// waitStep moves a PENDING timer or signal-wait step to WAITING. The caller adds its timer row.
func waitStep(b *pgx.Batch, x *execution, s *spec.Step) {
	b.Queue(`UPDATE step_execution SET status = 'WAITING' WHERE execution_id = $1 AND step_id = $2`, x.id, s.ID)
	evt := map[string]any{"step_id": s.ID}
	if s.Kind() == spec.Timer {
		evt["timer_ms"] = s.DurationMS
	} else {
		evt["signal"], evt["timeout_ms"] = s.Signal, s.TimeoutMS
	}
	b.Queue(appendEventSQL, x.id, "STEP_WAITING", evt, x.now)
}

// completeWaiting completes a WAITING step with output; by says what completed it (timer, signal).
func completeWaiting(b *pgx.Batch, x *execution, stepExecID int64, stepID string, output any, by string) {
	b.Queue(`UPDATE step_execution SET status = 'COMPLETED', output = $2 WHERE id = $1 AND status = 'WAITING'`, stepExecID, output)
	b.Queue(appendEventSQL, x.id, "STEP_COMPLETED", map[string]any{"step_id": stepID, "by": by}, x.now)
}

// failWaiting fails a WAITING signal-wait step whose signal did not arrive in time.
func failWaiting(b *pgx.Batch, x *execution, stepExecID int64, s *spec.Step, msg string) {
	b.Queue(`UPDATE step_execution SET status = 'FAILED', error = $2 WHERE id = $1 AND status = 'WAITING'`, stepExecID, msg)
	b.Queue(appendEventSQL, x.id, "SIGNAL_TIMED_OUT", map[string]any{"step_id": s.ID, "signal": s.Signal}, x.now)
	b.Queue(appendEventSQL, x.id, "STEP_FAILED", map[string]any{"step_id": s.ID, "attempts": 0}, x.now)
}

// completeAttempt records a leased task's successful attempt: task DONE, step COMPLETED with output.
func completeAttempt(b *pgx.Batch, x *execution, t *taskRow, output any) {
	releaseTask(b, t)
	endAttempt(b, x, t, "COMPLETED", "")
	b.Queue(`UPDATE step_execution SET status = 'COMPLETED', output = $2, attempt = $3, error = NULL WHERE id = $1`, t.stepExecID, output, t.attempts)
	b.Queue(appendEventSQL, x.id, "STEP_COMPLETED", map[string]any{"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker}, x.now)
}

// attemptFailedEvent maps how a leased attempt ended without success to its event type.
var attemptFailedEvent = map[string]string{"FAILED": "ATTEMPT_FAILED", "LEASE_EXPIRED": "LEASE_EXPIRED", "TIMED_OUT": "ATTEMPT_TIMED_OUT"}

// requeue ends a leased task's failed attempt (result: FAILED, LEASE_EXPIRED or TIMED_OUT) and
// makes the task READY again after delay. A zero delay is counted for the wake-up; a delayed retry
// is found by PollRecheck instead.
func requeue(b *pgx.Batch, x *execution, t *taskRow, result, msg string, delay time.Duration) {
	endAttempt(b, x, t, result, msg)
	b.Queue(`
		UPDATE task SET status = 'READY', lease_owner = NULL, lease_expires_at = NULL,
			fencing_token = fencing_token + 1, attempt_deadline = NULL,
			available_at = coalesce($3::timestamptz, now()) + make_interval(secs => $2)
		WHERE id = $1`, t.id, delay.Seconds(), x.now)
	b.Queue(`UPDATE step_execution SET attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg)
	b.Queue(appendEventSQL, x.id, attemptFailedEvent[result], map[string]any{
		"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker, "error": msg, "retry_in_ms": delay.Milliseconds()}, x.now)
	if delay == 0 {
		markReady(x, t.step.Queue)
	}
}

// giveUp ends a leased task's failed attempt (as requeue) for good: task DONE, step FAILED.
func giveUp(b *pgx.Batch, x *execution, t *taskRow, result, msg string) {
	endAttempt(b, x, t, result, msg)
	releaseTask(b, t)
	b.Queue(`UPDATE step_execution SET status = 'FAILED', attempt = $2, error = $3 WHERE id = $1`, t.stepExecID, t.attempts, msg)
	b.Queue(appendEventSQL, x.id, attemptFailedEvent[result], map[string]any{
		"step_id": t.stepID, "attempt": t.attempts, "worker_id": t.worker, "error": msg}, x.now)
	b.Queue(appendEventSQL, x.id, "STEP_FAILED", map[string]any{"step_id": t.stepID, "attempts": t.attempts}, x.now)
}

// cancelSteps stops all of x's open work: open attempts end CANCELLED, READY and LEASED tasks are
// CANCELLED (leased ones lose their lease), and unfinished steps are CANCELLED.
func cancelSteps(b *pgx.Batch, x *execution) {
	b.Queue(`UPDATE attempt a SET ended_at = coalesce($2::timestamptz, now()), result = 'CANCELLED' FROM task t
	         WHERE a.task_id = t.id AND t.execution_id = $1 AND a.ended_at IS NULL`, x.id, x.now)
	b.Queue(`UPDATE task SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1
	         WHERE execution_id = $1 AND status IN ('READY', 'LEASED')`, x.id)
	b.Queue(`UPDATE step_execution SET status = 'CANCELLED' WHERE execution_id = $1 AND status IN ('PENDING', 'SCHEDULED', 'WAITING')`, x.id)
}

// releaseTask moves a leased task to DONE, dropping its lease and bumping its fencing token.
func releaseTask(b *pgx.Batch, t *taskRow) {
	b.Queue(`UPDATE task SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1 WHERE id = $1`, t.id)
}

func endAttempt(b *pgx.Batch, x *execution, t *taskRow, result, msg string) {
	b.Queue(`UPDATE attempt SET ended_at = coalesce($5::timestamptz, now()), result = $3, error = nullif($4, '') WHERE task_id = $1 AND attempt_no = $2`,
		t.id, t.attempts, result, msg, x.now)
	x.ended = append(x.ended, endedAttempt{taskID: t.id, stepID: t.stepID, attempt: t.attempts, result: result})
}

// markReady counts a task made claimable now on queue (a step's own name for it), for the transition's post-commit wake-up.
func markReady(x *execution, queue string) {
	if x.ready == nil {
		x.ready = map[string]int{}
	}
	x.ready[scoped(x.ns, queue)]++
}
