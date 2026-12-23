package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// txn is a Transition's transaction. Statements are queued and travel together, so a Transition costs a
// round trip per read instead of one per statement: BEGIN goes out with the first read (the lock) and
// COMMIT with the last writes. That matters most because the execution's row stays locked throughout.
// If a statement fails, Postgres skips the rest of its batch, COMMIT included.
type txn struct {
	conn *pgxpool.Conn
	b    *pgx.Batch
}

// inTxn runs fn in a transaction, committing if it returns nil.
func (e *Engine) inTxn(ctx context.Context, fn func(*txn) error) (err error) {
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release() // closes the connection if it is still in a transaction
	tx := &txn{conn: conn, b: &pgx.Batch{}}
	tx.Queue("begin")
	if err = fn(tx); err == nil {
		tx.Queue("commit")
		err = tx.flush(ctx)
	}
	if err != nil {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, _ = conn.Exec(rctx, "rollback")
	}
	return err
}

// Queue adds a statement to send with the next read or the commit; its error surfaces there.
func (tx *txn) Queue(sql string, args ...any) *pgx.QueuedQuery { return tx.b.Queue(sql, args...) }

// flush sends what is queued.
func (tx *txn) flush(ctx context.Context) error {
	b := tx.b
	tx.b = &pgx.Batch{}
	return tx.conn.SendBatch(ctx, b).Close()
}

// queueRow queues a query for one row, scanned into dest when it is sent; found, if set, says whether there was one.
// Without found, no row is pgx.ErrNoRows.
func (tx *txn) queueRow(found *bool, dest []any, sql string, args ...any) {
	tx.Queue(sql, args...).QueryRow(func(r pgx.Row) error {
		err := r.Scan(dest...)
		if found != nil && (err == nil || errors.Is(err, pgx.ErrNoRows)) {
			*found = err == nil
			return nil
		}
		return err
	})
}

// readRow sends what is queued and then this query, so it sees every write before it.
func (tx *txn) readRow(ctx context.Context, dest []any, sql string, args ...any) (found bool, err error) {
	tx.queueRow(&found, dest, sql, args...)
	err = tx.flush(ctx)
	return found, err
}

// event adds a history event at the Transition's time. writeEvents stores them all at once.
func (x *execution) event(typ string, data map[string]any) {
	var d *string // NULL without data
	if data != nil {
		b, _ := json.Marshal(data) // strings and numbers only: can't fail
		s := string(b)
		d = &s
	}
	x.events.types, x.events.data = append(x.events.types, typ), append(x.events.data, d)
}

// writeEvents queues the Transition's events. The execution's version column is the sequence counter, so
// seq numbers are gapless. One UPDATE covers them all: each one leaves a dead copy of the row behind.
func writeEvents(tx *txn, x *execution) {
	if len(x.events.types) == 0 {
		return
	}
	tx.Queue(`
		WITH v AS (UPDATE workflow_execution SET version = version + cardinality($2::text[]), updated_at = coalesce($4::timestamptz, now())
		           WHERE id = $1 RETURNING version - cardinality($2::text[]) AS before)
		INSERT INTO history_event (execution_id, seq, type, data, at)
		SELECT $1, v.before + e.n, e.type, e.data::jsonb, coalesce($4::timestamptz, now())
		FROM v, unnest($2::text[], $3::text[]) WITH ORDINALITY AS e(type, data, n)`, x.id, x.events.types, x.events.data, x.now)
}
