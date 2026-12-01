package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// Signal delivers an external event (an approval, a webhook) to a running execution. The first
// signal-wait step waiting for name completes with payload as its output; if none is waiting yet,
// the signal is buffered until one is. With an idempotency key, repeating the same signal is a no-op
// (a retried webhook is counted once) and reusing the key with a different signal is ErrConflict.
func (e *Engine) Signal(ctx context.Context, execID, name string, payload json.RawMessage, idempotencyKey string) error {
	if !spec.ValidID(name) {
		return fmt.Errorf("%w: invalid signal name %q", ErrInvalid, name)
	}
	var data any
	if len(payload) > 0 {
		if !json.Valid(payload) {
			return fmt.Errorf("%w: payload is not valid JSON", ErrInvalid)
		}
		data = payload
	}
	err := e.signal(ctx, execID, name, data, payload, idempotencyKey)
	if isUniqueViolation(err, "idempotency_record_pkey") {
		err = e.signal(ctx, execID, name, data, payload, idempotencyKey) // a concurrent duplicate committed first
	}
	return err
}

func (e *Engine) signal(ctx context.Context, execID, name string, data any, payload json.RawMessage, idempotencyKey string) error {
	key := ""
	h := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s", name, payload))
	reqHash := hex.EncodeToString(h[:])
	if idempotencyKey != "" {
		key = "signal:" + execID + ":" + idempotencyKey // namespaced: start keys share the table
		var prevHash string
		err := e.pool.QueryRow(ctx, `SELECT request_hash FROM idempotency_record WHERE key = $1`, key).Scan(&prevHash)
		if err == nil {
			if prevHash != reqHash {
				return fmt.Errorf("%w: idempotency key reused with a different signal", ErrConflict)
			}
			return nil
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	return e.transition(ctx, e.existingExecution(execID), func(tx pgx.Tx, x *execution, _ *taskRow) error {
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO signal (execution_id, name, payload, created_at) VALUES ($1, $2, $3, coalesce($4::timestamptz, now())) RETURNING id`,
			x.id, name, data, x.now).Scan(&id); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, x, "SIGNAL_RECEIVED", map[string]any{"name": name, "signal_id": id}); err != nil {
			return err
		}
		for i := range x.wf.Steps {
			s := &x.wf.Steps[i]
			if s.Kind() != spec.SignalWait || s.Signal != name {
				continue
			}
			ok, err := e.deliverSignal(ctx, tx, x, s)
			if err != nil {
				return err
			}
			if ok {
				break // delivered to the first waiting step
			}
		}
		if key == "" {
			return nil
		}
		_, err := tx.Exec(ctx, `INSERT INTO idempotency_record (key, request_hash, response) VALUES ($1, $2, '{}')`, key, reqHash)
		return err
	})
}

// deliverSignal gives the oldest buffered signal named s.Signal to step s if s is WAITING, completing
// it with the signal's payload as output. Reports whether it did. Lock order: execution, then signal.
func (e *Engine) deliverSignal(ctx context.Context, tx pgx.Tx, x *execution, s *spec.Step) (bool, error) {
	var stepExecID, sigID int64
	var payload json.RawMessage
	err := tx.QueryRow(ctx, `
		SELECT st.id, sg.id, sg.payload
		FROM step_execution st, LATERAL (
			SELECT id, payload FROM signal
			WHERE execution_id = st.execution_id AND name = $3 AND consumed_by IS NULL
			ORDER BY id LIMIT 1 FOR UPDATE) sg
		WHERE st.execution_id = $1 AND st.step_id = $2 AND st.status = 'WAITING'`,
		x.id, s.ID, s.Signal).Scan(&stepExecID, &sigID, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // not waiting, or nothing buffered
	} else if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE signal SET consumed_by = $2 WHERE id = $1`, sigID, stepExecID); err != nil {
		return false, err
	}
	var out any
	if payload != nil {
		out = payload
	}
	return true, completeWaitingStep(ctx, tx, x, stepExecID, s.ID, out, "signal")
}
