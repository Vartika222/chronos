package engine

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Archiving. A run that ended more than ArchiveAfter ago has its step, task, attempt, history, timer and
// signal rows (about 28 for a five-step run) replaced by one row of run_archive, in one transaction. What claims
// and reports work on then stays the size of recent work, however many runs are kept. GetExecution, History and
// Attempts read a run from either place (fromArchive); nothing else reads an ended run's rows.

// archiveBatch is how many runs one transaction moves.
const archiveBatch = 100

// ArchiveOnce archives every run that is due and returns how many it moved. Safe to run on every server at
// once: they skip each other's rows.
func (e *Engine) ArchiveOnce(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := e.archiveRuns(ctx)
		total += n
		if err != nil || n < archiveBatch {
			return total, err
		}
	}
}

func (e *Engine) archiveRuns(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, e.PassTimeout)
	defer cancel()
	var ids []string
	err := e.inTxn(ctx, func(tx *txn) error {
		// The run's lock comes first, as in a Transition. The status list is workflow_execution_archivable_idx's.
		if _, err := tx.readRow(ctx, []any{&ids}, `
			SELECT coalesce(array_agg(id::text), '{}') FROM (
				SELECT id FROM workflow_execution
				WHERE NOT archived AND status IN ('COMPLETED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'COMPENSATION_FAILED')
				  AND created_at < coalesce($1::timestamptz, now()) - make_interval(secs => $2)
				  AND updated_at < coalesce($1::timestamptz, now()) - make_interval(secs => $2)
				ORDER BY created_at LIMIT $3 FOR UPDATE SKIP LOCKED) due`, e.now(), e.ArchiveAfter.Seconds(), archiveBatch); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		tx.Queue(`
			INSERT INTO run_archive (execution_id, steps, attempts, history, signals, archived_at)
			SELECT x.id,
			       coalesce((SELECT jsonb_agg(jsonb_build_object('step_id', step_id, 'status', status, 'attempt', attempt,
			                                                     'output', output, 'error', coalesce(error, '')) ORDER BY id)
			                 FROM step_execution WHERE execution_id = x.id), '[]'),
			       coalesce((SELECT jsonb_agg(jsonb_build_object('step_id', s.step_id, 'attempt', a.attempt_no, 'worker_id', a.worker_id,
			                                                     'started_at', a.started_at, 'ended_at', a.ended_at,
			                                                     'result', coalesce(a.result, ''), 'error', coalesce(a.error, '')) ORDER BY a.started_at, a.id)
			                 FROM task t JOIN attempt a ON a.task_id = t.id JOIN step_execution s ON s.id = t.step_execution_id
			                 WHERE t.execution_id = x.id), '[]'),
			       coalesce((SELECT jsonb_agg(jsonb_build_object('seq', seq, 'type', type, 'data', data, 'at', at) ORDER BY seq)
			                 FROM history_event WHERE execution_id = x.id), '[]'),
			       coalesce((SELECT jsonb_agg(to_jsonb(g) ORDER BY id) FROM signal g WHERE execution_id = x.id), '[]'),
			       coalesce($2::timestamptz, now())
			FROM unnest($1::uuid[]) AS x(id)`, ids, e.now())
		tx.Queue(`DELETE FROM attempt USING task WHERE attempt.task_id = task.id AND task.execution_id = ANY($1::uuid[])`, ids)
		for _, table := range []string{"history_event", "timer", "signal", "task", "step_execution"} { // rows before what they reference
			tx.Queue(`DELETE FROM `+table+` WHERE execution_id = ANY($1::uuid[])`, ids)
		}
		tx.Queue(`UPDATE workflow_execution SET archived = true WHERE id = ANY($1::uuid[])`, ids)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(ids), nil
}

// fromArchive returns rows unless there are none, and then what run_archive has in column for the run, if
// anything. Looking in the archive second can't miss a run that is archived in between.
func fromArchive[T any](ctx context.Context, e *Engine, id, column string, rows []T) ([]T, error) {
	if len(rows) > 0 {
		return rows, nil
	}
	err := e.pool.QueryRow(ctx, `SELECT `+column+` FROM run_archive WHERE execution_id = $1`, id).Scan(&rows)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return rows, err
}

func (e *Engine) archiveLoop(ctx context.Context) {
	if e.ArchiveAfter <= 0 {
		return
	}
	t := time.NewTicker(min(e.ArchiveAfter, 10*time.Second))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := e.ArchiveOnce(ctx); err != nil && ctx.Err() == nil {
				e.log.Error("archive", "err", err)
			} else if n > 0 {
				e.log.Info("archived ended runs", "count", n)
			}
		}
	}
}
