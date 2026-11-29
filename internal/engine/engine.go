// Package engine holds Chronos's coordinator, dispatcher and lease sweeper.
// All state lives in Postgres; an Engine can be killed at any time and any number can run at once.
//
// Lock order, to avoid deadlocks: workflow_execution row first, then task rows.
// The dispatcher's claim locks only a task row and never takes an execution lock.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound   = errors.New("not found")
	ErrInvalid    = errors.New("invalid request")
	ErrConflict   = errors.New("conflict")
	ErrStaleToken = errors.New("stale fencing token: lease lost")
)

const notifyChannel = "chronos_tasks"

type Engine struct {
	pool *pgxpool.Pool
	log  *slog.Logger

	LeaseTTL      time.Duration // lease granted per claim and per heartbeat
	SweepInterval time.Duration // how often expired leases are reclaimed
	PollRecheck   time.Duration // long-poll recheck when no NOTIFY arrives (catches backoffs coming due)

	defs sync.Map // "name@version" -> *spec.Workflow; definitions are immutable, so caching is safe

	mu   sync.Mutex
	wake chan struct{} // closed and replaced whenever a task may have become ready
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Engine {
	return &Engine{
		pool: pool, log: log,
		LeaseTTL: 30 * time.Second, SweepInterval: 2 * time.Second, PollRecheck: time.Second,
		wake: make(chan struct{}),
	}
}

// Run listens for task notifications and sweeps expired leases until ctx is done.
func (e *Engine) Run(ctx context.Context) {
	go e.listen(ctx)
	t := time.NewTicker(e.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := e.SweepOnce(ctx); err != nil && ctx.Err() == nil {
				e.log.Error("sweep", "err", err)
			} else if n > 0 {
				e.log.Info("reclaimed expired leases", "count", n)
			}
		}
	}
}

func (e *Engine) listen(ctx context.Context) {
	for ctx.Err() == nil {
		if err := e.listenOnce(ctx); err != nil && ctx.Err() == nil {
			e.log.Error("listen", "err", err)
			time.Sleep(time.Second)
		}
	}
}

func (e *Engine) listenOnce(ctx context.Context) error {
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN "+notifyChannel); err != nil {
		return err
	}
	e.signal() // we may have missed notifications while reconnecting
	for {
		// shortcut: every notification wakes every poller regardless of queue; per-queue channels if herds show up in profiles.
		if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
			return err
		}
		e.signal()
	}
}

func (e *Engine) signal() {
	e.mu.Lock()
	close(e.wake)
	e.wake = make(chan struct{})
	e.mu.Unlock()
}

func (e *Engine) wakeChan() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.wake
}

func (e *Engine) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, e.pool, fn)
}

type queryer interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (e *Engine) workflow(ctx context.Context, q queryer, name string, version int) (*spec.Workflow, error) {
	key := fmt.Sprintf("%s@%d", name, version)
	if w, ok := e.defs.Load(key); ok {
		return w.(*spec.Workflow), nil
	}
	var raw []byte
	err := q.QueryRow(ctx, `SELECT spec FROM workflow_definition WHERE name = $1 AND version = $2`, name, version).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("workflow %s: %w", key, ErrNotFound)
	} else if err != nil {
		return nil, err
	}
	w := new(spec.Workflow)
	if err := json.Unmarshal(raw, w); err != nil {
		return nil, err
	}
	e.defs.Store(key, w)
	return w, nil
}

// execution is the locked view of one workflow run that coordinator decisions are made from.
type execution struct {
	id     string
	status string
	wf     *spec.Workflow
}

// lockExecution takes the row lock that serialises every transition of one execution.
func (e *Engine) lockExecution(ctx context.Context, tx pgx.Tx, id string) (*execution, error) {
	x := &execution{id: id}
	var name string
	var version int
	err := tx.QueryRow(ctx, `SELECT status, def_name, def_version FROM workflow_execution WHERE id = $1 FOR UPDATE`, id).
		Scan(&x.status, &name, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	x.wf, err = e.workflow(ctx, tx, name, version)
	return x, err
}

// appendEvent writes the next history event. The execution's version column is the sequence
// counter, so seq numbers are gapless and the UPDATE also serialises concurrent writers.
func appendEvent(ctx context.Context, tx pgx.Tx, execID, typ string, data any) error {
	_, err := tx.Exec(ctx, `
		WITH v AS (UPDATE workflow_execution SET version = version + 1, updated_at = now() WHERE id = $1 RETURNING version)
		INSERT INTO history_event (execution_id, seq, type, data) SELECT $1, version, $2, $3 FROM v`,
		execID, typ, data)
	return err
}
