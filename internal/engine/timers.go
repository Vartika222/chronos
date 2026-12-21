package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// FireTimersOnce fires every timer that is due: a timer step completes (and its dependents are
// scheduled), a DEADLINE ends its execution as TIMED_OUT, and a SIGNAL_TIMEOUT fails a signal-wait
// step that is still waiting, which fails the execution. Each firing is a Transition that
// re-checks the timer under the execution lock, so a timer fires once even with every server
// firing at the same time. Returns how many timers this call fired.
func (e *Engine) FireTimersOnce(ctx context.Context) (int, error) {
	// One batch per tick capped every server at 100 timers per TimerInterval: a backlog of due
	// timers (phase 10: 100,000 runs) then held throughput at ~200 tasks/s. Drain it instead.
	total := 0
	for {
		n, listed, err := e.fireTimerBatch(ctx)
		total += n
		if err != nil || listed < timerBatch || n == 0 {
			return total, err
		}
	}
}

type dueTimer struct {
	id     int64
	execID string
}

const (
	timerBatch       = 100
	timerParallelism = 8
)

// fireTimerBatch fires the timerBatch longest-overdue timers (or all, if fewer). It returns how many it fired
// and how many it listed (fewer than timerBatch means none were left).
func (e *Engine) fireTimerBatch(ctx context.Context) (int, int, error) {
	ctx, cancel := context.WithTimeout(everyNamespace(ctx), e.PassTimeout)
	defer cancel()
	rows, err := e.pool.Query(ctx, `
		SELECT id, execution_id FROM timer
		WHERE status = 'PENDING' AND fire_at <= coalesce($1::timestamptz, now())
		ORDER BY fire_at LIMIT $2`, e.now(), timerBatch)
	if err != nil {
		return 0, 0, err
	}
	timers, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (dueTimer, error) {
		var d dueTimer
		return d, r.Scan(&d.id, &d.execID)
	})
	if err != nil {
		return 0, 0, err
	}
	// One at a time, a busy server fired about 20 timers/s and fell minutes behind (phase 10), so
	// fire them in parallel; each server walks the batch in its own order so they collide less.
	rand.Shuffle(len(timers), func(i, j int) { timers[i], timers[j] = timers[j], timers[i] })
	var n atomic.Int64
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(timerParallelism)
	for _, d := range timers {
		g.Go(func() error {
			return e.fireTimer(ctx, d, &n)
		})
	}
	err = g.Wait()
	return int(n.Load()), len(timers), err
}

// fireTimer fires one due timer, counting it in n, unless another server got there first.
func (e *Engine) fireTimer(ctx context.Context, d dueTimer, n *atomic.Int64) error {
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
		return nil // the execution ended after we listed this timer; ending it cancelled the timer
	}
	if err != nil {
		return err
	}
	if fired {
		n.Add(1)
	}
	return nil
}

// expireSignalWait fails a signal-wait step whose timeout passed before its signal arrived (a
// delivered signal cancels the timer), and with it the execution, which compensates as usual.
func expireSignalWait(ctx context.Context, tx pgx.Tx, x *execution, stepExecID int64, s *spec.Step) error {
	msg := fmt.Sprintf("step %s: no %q signal within %d ms", s.ID, s.Signal, s.TimeoutMS)
	b := &pgx.Batch{}
	failWaiting(b, x, stepExecID, s, msg)
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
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
