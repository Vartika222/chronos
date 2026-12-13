package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// FireTimersOnce fires every timer that is due: a timer step completes (and its dependents are
// scheduled), a DEADLINE ends its execution as TIMED_OUT, and a SIGNAL_TIMEOUT fails a signal-wait
// step that is still waiting, which fails the execution. Each firing is a Transition that
// re-checks the timer under the execution lock, so a timer fires once even with every server
// firing at the same time. Returns how many timers this call fired.
func (e *Engine) FireTimersOnce(ctx context.Context) (int, error) {
	rows, err := e.pool.Query(ctx, `
		SELECT id, execution_id FROM timer
		WHERE status = 'PENDING' AND fire_at <= coalesce($1::timestamptz, now())
		ORDER BY fire_at LIMIT 100`, e.now())
	if err != nil {
		return 0, err
	}
	type due struct {
		id     int64
		execID string
	}
	timers, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (due, error) {
		var d due
		return d, r.Scan(&d.id, &d.execID)
	})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, d := range timers {
		fired := false
		err := e.transition(ctx, e.existingExecution(d.execID), func(tx pgx.Tx, x *execution, _ *taskRow) error {
			var kind string
			var stepExecID *int64
			var stepID *string
			err := tx.QueryRow(ctx, `
				SELECT t.kind, t.step_execution_id, s.step_id
				FROM timer t LEFT JOIN step_execution s ON s.id = t.step_execution_id
				WHERE t.id = $1 AND t.status = 'PENDING' AND t.fire_at <= coalesce($2::timestamptz, now())
				FOR UPDATE OF t`, d.id, x.now).Scan(&kind, &stepExecID, &stepID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // another server fired it, or it was cancelled
			} else if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE timer SET status = 'FIRED' WHERE id = $1`, d.id); err != nil {
				return err
			}
			fired = true
			switch kind {
			case "DEADLINE":
				return end(ctx, tx, x, StatusTimedOut, "deadline exceeded")
			case "SIGNAL_TIMEOUT":
				return expireSignalWait(ctx, tx, x, *stepExecID, x.wf.Step(*stepID))
			}
			if err := appendEvent(ctx, tx, x, "TIMER_FIRED", map[string]any{"step_id": *stepID}); err != nil {
				return err
			}
			return completeWaitingStep(ctx, tx, x, *stepExecID, *stepID, nil, "timer")
		})
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
			continue // the execution ended after we listed this timer; ending it cancelled the timer
		}
		if err != nil {
			return n, err
		}
		if fired {
			n++
		}
	}
	return n, nil
}

// expireSignalWait fails a signal-wait step whose timeout passed before its signal arrived (a
// delivered signal cancels the timer), and with it the execution, which compensates as usual.
func expireSignalWait(ctx context.Context, tx pgx.Tx, x *execution, stepExecID int64, s *spec.Step) error {
	msg := fmt.Sprintf("step %s: no %q signal within %d ms", s.ID, s.Signal, s.TimeoutMS)
	if _, err := tx.Exec(ctx, `UPDATE step_execution SET status = 'FAILED', error = $2 WHERE id = $1 AND status = 'WAITING'`, stepExecID, msg); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x, "SIGNAL_TIMED_OUT", map[string]any{"step_id": s.ID, "signal": s.Signal}); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, x, "STEP_FAILED", map[string]any{"step_id": s.ID, "attempts": 0}); err != nil {
		return err
	}
	return end(ctx, tx, x, StatusFailed, msg)
}

func (e *Engine) timerLoop(ctx context.Context) {
	t := time.NewTicker(e.TimerInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := e.FireTimersOnce(ctx); err != nil && ctx.Err() == nil {
				e.log.Error("timers", "err", err)
			} else if n > 0 {
				e.log.Info("fired timers", "count", n)
			}
		}
	}
}
