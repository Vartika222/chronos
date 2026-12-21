package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// SweepOnce reclaims leased tasks whose lease expired (LEASE_EXPIRED: the worker stopped
// heartbeating) or whose attempt ran past the step's timeout (TIMED_OUT). Each becomes a failed
// attempt that is retried or failed per the step's retry policy. Safe to run on every server at once.
func (e *Engine) SweepOnce(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(everyNamespace(ctx), e.PassTimeout)
	defer cancel()
	rows, err := e.pool.Query(ctx, `
		SELECT id FROM task WHERE status = 'LEASED' AND lease_expires_at < coalesce($1::timestamptz, now())
		UNION
		SELECT id FROM task WHERE status = 'LEASED' AND attempt_deadline < coalesce($1::timestamptz, now())
		LIMIT 100`, e.now())
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		reclaimed := false
		err := e.transition(ctx, e.anyTask(id), func(tx pgx.Tx, x *execution, t *taskRow) error {
			switch {
			case t.status != "LEASED":
				return nil // a report or another sweeper got here first
			case t.timedOut:
				reclaimed = true
				return e.failAttempt(ctx, tx, x, t, "TIMED_OUT", fmt.Sprintf("step timed out after %d ms", t.step.TimeoutMS), false, 0)
			case t.expired:
				reclaimed = true
				return e.failAttempt(ctx, tx, x, t, "LEASE_EXPIRED", "lease expired", false, 0)
			}
			return nil // a heartbeat got here first
		})
		if errors.Is(err, ErrConflict) {
			continue // the execution ended (e.g. cancelled) after we listed this task
		}
		if err != nil {
			return n, err
		}
		if reclaimed {
			n++
		}
	}
	return n, nil
}
