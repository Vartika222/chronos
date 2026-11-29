// Package engine holds Chronos's coordinator, dispatcher and lease sweeper.
// All state lives in Postgres; an Engine can be killed at any time and any number can run at once.
//
// Lock order, to avoid deadlocks: workflow_execution row first, then task rows.
// The dispatcher's claim locks only a task row and never takes an execution lock.
package engine

import (
	"context"
	"crypto/rand"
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
	seen sync.Map // worker id -> time of last registry write from Poll

	id        string // this instance, so it can ignore its own NOTIFYs
	waiters   waiters
	pendingMu sync.Mutex
	pending   map[string]int // ready counts per queue not yet sent to other servers
	notify    chan struct{}  // buffered(1): a NOTIFY is pending; further kicks coalesce into it
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Engine {
	return &Engine{
		pool: pool, log: log,
		LeaseTTL: 30 * time.Second, SweepInterval: 2 * time.Second, PollRecheck: time.Second,
		id: rand.Text(), pending: map[string]int{}, notify: make(chan struct{}, 1),
	}
}

// Run listens for task notifications and sweeps expired leases until ctx is done.
func (e *Engine) Run(ctx context.Context) {
	go e.listen(ctx)
	go e.notifier(ctx)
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
	ready  map[string]int // tasks made ready in this transaction, per queue; kicked after commit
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
	_, err := tx.Exec(ctx, appendEventSQL, execID, typ, data)
	return err
}

const appendEventSQL = `
	WITH v AS (UPDATE workflow_execution SET version = version + 1, updated_at = now() WHERE id = $1 RETURNING version)
	INSERT INTO history_event (execution_id, seq, type, data) SELECT $1, version, $2, $3 FROM v`
