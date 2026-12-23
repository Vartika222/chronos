package engine

import (
	"context"

	"chronos/spec"
)

// Saga compensation. When an execution fails or times out, every step with a compensate handler
// that started (was claimed at least once, so it may have had its effect even if it never reported)
// is undone, one at a time, newest first. Task ids grow in scheduling order and a step is scheduled
// only after its dependencies complete, so newest-first is a reverse topological order.
// A compensation is retried like its step; if it gives up, the rest still run and the execution
// ends as COMPENSATION_FAILED.

// nextCompensation returns the newest started step that has a compensate handler and no
// compensation yet, or nil.
func nextCompensation(ctx context.Context, tx *txn, x *execution) (*spec.Step, error) {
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
	found, err := tx.readRow(ctx, []any{&id}, `
		SELECT s.step_id FROM task t JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.execution_id = $1 AND t.attempts > 0 AND s.step_id = ANY($2)
		  AND NOT EXISTS (SELECT 1 FROM step_execution c WHERE c.execution_id = $1 AND c.step_id = s.step_id || $3)
		ORDER BY t.id DESC LIMIT 1`, x.id, ids, spec.CompensationSuffix)
	if err != nil || !found {
		return nil, err
	}
	return x.wf.Step(id), nil
}

// compensateNext schedules the next compensation of a COMPENSATING execution, or, when none is
// left, ends it (lifecycle.go).
func compensateNext(ctx context.Context, tx *txn, x *execution) error {
	s, err := nextCompensation(ctx, tx, x)
	if err != nil {
		return err
	}
	if s != nil {
		scheduleCompensation(tx, x, s)
		return nil
	}
	return compensated(ctx, tx, x)
}
