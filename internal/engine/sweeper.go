package engine

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// SweepOnce reclaims expired leases: each becomes a failed attempt (LEASE_EXPIRED) and is retried
// or failed per its retry policy. Safe to run on every server at once.
func (e *Engine) SweepOnce(ctx context.Context) (int, error) {
	rows, err := e.pool.Query(ctx, `SELECT id FROM task WHERE status = 'LEASED' AND lease_expires_at < now() ORDER BY lease_expires_at LIMIT 100`)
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
			if t.status != "LEASED" || !t.expired {
				return nil // a heartbeat, a report or another sweeper got here first
			}
			reclaimed = true
			return e.failAttempt(ctx, tx, x, t, "LEASE_EXPIRED", "lease expired", false)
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
