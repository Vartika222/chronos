package engine

import (
	"context"
	"errors"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// Saga compensation. When an execution fails or times out, every step with a compensate handler
// that started (was claimed at least once, so it may have had its effect even if it never reported)
// is undone, one at a time, newest first. Task ids grow in scheduling order and a step is scheduled
// only after its dependencies complete, so newest-first is a reverse topological order.
// A compensation is retried like its step; if it gives up, the rest still run and the execution
// ends as COMPENSATION_FAILED.

// nextCompensation returns the newest started step that has a compensate handler and no
// compensation yet, or nil.
func nextCompensation(ctx context.Context, tx pgx.Tx, x *execution) (*spec.Step, error) {
	var ids []string
	for _, s := range x.wf.Steps {
		if s.Compensate != "" {
			ids = append(ids, s.ID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var id string
	err := tx.QueryRow(ctx, `
		SELECT s.step_id FROM task t JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.execution_id = $1 AND t.attempts > 0 AND s.step_id = ANY($2)
		  AND NOT EXISTS (SELECT 1 FROM step_execution c WHERE c.execution_id = $1 AND c.step_id = s.step_id || $3)
		ORDER BY t.id DESC LIMIT 1`, x.id, ids, spec.CompensationSuffix).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return x.wf.Step(id), err
}

// scheduleCompensation makes s's compensation a READY task on s's queue.
func scheduleCompensation(ctx context.Context, tx pgx.Tx, x *execution, s *spec.Step) error {
	b := &pgx.Batch{}
	b.Queue(`
		WITH s AS (INSERT INTO step_execution (execution_id, step_id, status) VALUES ($1, $2, 'SCHEDULED') RETURNING id)
		INSERT INTO task (step_execution_id, execution_id, queue, priority, timeout_ms, status, available_at)
		SELECT id, $1, $3, $4, $5, 'READY', coalesce($6::timestamptz, clock_timestamp()) FROM s`,
		x.id, s.ID+spec.CompensationSuffix, s.Queue, s.Priority, s.TimeoutMS, x.now)
	b.Queue(appendEventSQL, x.id, "COMPENSATION_SCHEDULED", map[string]any{"step_id": s.ID, "activity": s.Compensate}, x.now)
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return err
	}
	if x.ready == nil {
		x.ready = map[string]int{}
	}
	x.ready[s.Queue]++
	return nil
}

// compensateNext schedules the next compensation of a COMPENSATING execution, or, when none is
// left, ends it with its end_status.
func compensateNext(ctx context.Context, tx pgx.Tx, x *execution) error {
	s, err := nextCompensation(ctx, tx, x)
	if err != nil {
		return err
	}
	if s != nil {
		return scheduleCompensation(ctx, tx, x, s)
	}
	var reason string
	if err := tx.QueryRow(ctx, `UPDATE workflow_execution SET status = end_status WHERE id = $1 RETURNING status, coalesce(error, '')`, x.id).
		Scan(&x.status, &reason); err != nil {
		return err
	}
	return appendEvent(ctx, tx, x, "WORKFLOW_"+x.status, map[string]any{"reason": reason})
}
