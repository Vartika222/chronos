package engine

import "context"

// Retention. An archived run is deleted for good DeleteAfter after it was archived: its archive row, saved
// calls, blobs, idempotency records and the run itself. A client's key that named the run is free again.

// DeleteOnce deletes every archived run that is due and returns how many. Safe to run on every server at
// once: they skip each other's rows.
func (e *Engine) DeleteOnce(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := e.deleteRuns(ctx)
		total += n
		if err != nil || n < archiveBatch {
			return total, err
		}
	}
}

func (e *Engine) deleteRuns(ctx context.Context) (int, error) {
	if e.DeleteAfter <= 0 {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, e.PassTimeout)
	defer cancel()
	var ids []string
	err := e.inTxn(ctx, func(tx *txn) error {
		if _, err := tx.readRow(ctx, []any{&ids}, `
			SELECT coalesce(array_agg(id::text), '{}') FROM (
				SELECT x.id FROM run_archive a JOIN workflow_execution x ON x.id = a.execution_id
				WHERE a.archived_at < coalesce($1::timestamptz, now()) - make_interval(secs => $2)
				ORDER BY a.archived_at LIMIT $3 FOR UPDATE OF x SKIP LOCKED) due`, e.now(), e.DeleteAfter.Seconds(), archiveBatch); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		for _, table := range []string{"run_archive", "step_memo", "blob"} { // rows before what they reference
			tx.Queue(`DELETE FROM `+table+` WHERE execution_id = ANY($1::uuid[])`, ids)
		}
		tx.Queue(`DELETE FROM idempotency_record WHERE response->>'id' = ANY($1::text[])`, ids)
		tx.Queue(`UPDATE workflow_execution SET retry_of = NULL WHERE retry_of = ANY($1::uuid[])`, ids)
		tx.Queue(`DELETE FROM workflow_execution WHERE id = ANY($1::uuid[])`, ids)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(ids), nil
}
