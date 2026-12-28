package engine

import (
	"context"
	"fmt"

	"chronos/spec"
)

// The Execution lifecycle: the only code that changes an execution's status. Every move writes the
// status once and appends its WORKFLOW_<status> event in the same transaction.
//
//	RUNNING ──complete──▶ COMPLETED
//	RUNNING ──end──▶ CANCELLED, or FAILED / TIMED_OUT when nothing started needs undoing
//	RUNNING ──end──▶ COMPENSATING ──compensated──▶ end_status: FAILED, TIMED_OUT or COMPENSATION_FAILED

// Status is an execution's status.
type Status string

const (
	StatusRunning            Status = "RUNNING"
	StatusCompensating       Status = "COMPENSATING" // undoing started steps; end_status says how it ends
	StatusCompleted          Status = "COMPLETED"
	StatusFailed             Status = "FAILED"
	StatusTimedOut           Status = "TIMED_OUT"
	StatusCancelled          Status = "CANCELLED"
	StatusCompensationFailed Status = "COMPENSATION_FAILED" // a compensation gave up; the rest still ran
)

// mayChange reports whether a transition may change x: only while it is RUNNING, except that while
// it is COMPENSATING its compensation tasks may still report.
func mayChange(x *execution, t *taskRow) error {
	if x.status == StatusRunning || x.status == StatusCompensating && t != nil && t.compensates != "" {
		return nil
	}
	return fmt.Errorf("%w: execution is %s", ErrConflict, x.status)
}

// complete ends a RUNNING execution whose steps have all settled; the outputs of those that ran are its output.
func complete(tx *txn, x *execution) {
	tx.Queue(`
		UPDATE workflow_execution SET status = $2,
			output = (SELECT jsonb_object_agg(step_id, output) FROM step_execution WHERE execution_id = $1 AND status = 'COMPLETED')
		WHERE id = $1`, x.id, StatusCompleted)
	tx.Queue(`UPDATE timer SET status = 'CANCELLED' WHERE execution_id = $1 AND status = 'PENDING'`, x.id) // the deadline timer, if any
	x.event("WORKFLOW_"+string(StatusCompleted), nil)
	x.status = StatusCompleted
}

// end ends a RUNNING execution as FAILED, TIMED_OUT or CANCELLED and revokes all its outstanding
// work: open attempts, live tasks, waiting steps and pending timers. A FAILED or TIMED_OUT execution
// with a started step to undo becomes COMPENSATING instead, with end_status = status, and its first
// compensation is scheduled. Cancel never compensates (ADR 0005).
func end(ctx context.Context, tx *txn, x *execution, status Status, reason string) error {
	var undo *spec.Step
	if status != StatusCancelled {
		var err error
		if undo, err = nextCompensation(ctx, tx, x); err != nil {
			return err
		}
	}
	next, evt := status, map[string]any{"reason": reason}
	var endStatus any // NULL unless compensating
	if undo != nil {
		next, endStatus, evt["then"] = StatusCompensating, status, status
	}
	tx.Queue(`UPDATE workflow_execution SET status = $2, end_status = $3, error = $4 WHERE id = $1`, x.id, next, endStatus, reason)
	cancelSteps(tx, x)
	tx.Queue(`UPDATE timer SET status = 'CANCELLED' WHERE execution_id = $1 AND status = 'PENDING'`, x.id)
	x.event("WORKFLOW_"+string(next), evt)
	if undo != nil {
		scheduleCompensation(tx, x, undo)
	}
	x.status = next // so the transition knows not to advance
	return nil
}

// compensated ends a COMPENSATING execution, once no compensation is left, with its end_status.
func compensated(ctx context.Context, tx *txn, x *execution) error {
	var reason string
	if _, err := tx.readRow(ctx, []any{&x.status, &reason},
		`UPDATE workflow_execution SET status = end_status WHERE id = $1 RETURNING status, coalesce(error, '')`, x.id); err != nil {
		return err
	}
	x.event("WORKFLOW_"+string(x.status), map[string]any{"reason": reason})
	return nil
}

// compensationGaveUp records that a compensation gave up: the rest still run, and then the
// execution ends COMPENSATION_FAILED.
func compensationGaveUp(tx *txn, x *execution) {
	tx.Queue(`UPDATE workflow_execution SET end_status = $2 WHERE id = $1`, x.id, StatusCompensationFailed)
}
