// Package engine holds Chronos's coordinator, dispatcher and lease sweeper.
// All state lives in Postgres; an Engine can be killed at any time and any number can run at once.
//
// Lock order, to avoid deadlocks: workflow_execution row first, then task, timer or signal rows.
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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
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
	TimerInterval time.Duration // how often due timers are fired (timers fire within about this of their due time)
	PassTimeout   time.Duration // limit on one pass of a background loop: a query to a database host that vanished mid-failover could otherwise hang it for 15 minutes (TCP retries)

	// ArchiveAfter is how long after a run ends its rows leave the busy tables (archive.go). 0 = never. Set it before Run.
	ArchiveAfter time.Duration

	// DeleteAfter is how long an archived run is kept before it is deleted for good (retention.go). 0 = forever. Set it before Run.
	DeleteAfter time.Duration

	// Clock is the time every lease, backoff, timer and deadline is measured on. nil (the default)
	// means Postgres now(), the one clock all servers share; tests set a fake one to jump time.
	// Set it before Run or any other call.
	Clock Clock

	// ProviderLimits caps how many tasks of each provider (a step's provider field) are leased at
	// once per namespace, across every worker and server, so one tenant can't use up another's share.
	// A provider not listed has no limit. Set it before Run.
	// shortcut: per-server config, so every server must be given the same limits; move to a table if they need to change live.
	ProviderLimits map[string]int

	// Tracer, if set, receives one span per ended attempt and one per saved LLM call. Set it before Run.
	Tracer trace.Tracer

	metrics *metrics

	defs sync.Map      // "namespace/name@version" -> *spec.Workflow; definitions are immutable, so caching is safe
	keys sync.Map      // SHA-256 of an API key -> cachedKey
	auth chan struct{} // slots for looking up keys not in the cache
	seen sync.Map      // worker id -> seenWorker: last registry write from Poll

	id        string // this instance, so it can ignore its own NOTIFYs
	waiters   waiters
	claimMu   sync.Mutex
	claiming  map[string]*claimGroup // queue lists with a claim in progress -> who waits for the next one
	pendingMu sync.Mutex
	pending   map[string]int // ready counts per queue not yet sent to other servers
	notify    chan struct{}  // buffered(1): a NOTIFY is pending; further kicks coalesce into it
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Engine {
	e := &Engine{
		pool: pool, log: log,
		LeaseTTL: 30 * time.Second, SweepInterval: 2 * time.Second, PollRecheck: time.Second, TimerInterval: 500 * time.Millisecond, PassTimeout: 30 * time.Second,
		id: rand.Text(), pending: map[string]int{}, claiming: map[string]*claimGroup{}, notify: make(chan struct{}, 1), auth: make(chan struct{}, maxKeyLookups),
	}
	e.metrics = newMetrics(e)
	return e
}

// Clock supplies "now". See Engine.Clock.
type Clock interface{ Now() time.Time }

// now is the time to pass to SQL as a timestamptz parameter: nil (NULL) means "use Postgres now()",
// which every time-related statement does with coalesce($n::timestamptz, now()).
func (e *Engine) now() any {
	if e.Clock == nil {
		return nil
	}
	return e.Clock.Now()
}

// Run listens for task notifications and does the background work until ctx is done.
func (e *Engine) Run(ctx context.Context) {
	go e.listen(ctx)
	go e.notifier(ctx)
	go e.every(ctx, e.TimerInterval, "fired timers", e.FireTimersOnce)
	go e.every(ctx, e.TimerInterval, "started scheduled runs", e.StartScheduledOnce)
	if e.ArchiveAfter > 0 {
		go e.every(ctx, min(e.ArchiveAfter, 10*time.Second), "archived ended runs", e.ArchiveOnce)
	}
	if e.DeleteAfter > 0 {
		go e.every(ctx, min(e.DeleteAfter, time.Minute), "deleted old runs", e.DeleteOnce)
	}
	e.every(ctx, e.SweepInterval, "reclaimed expired leases", func(ctx context.Context) (int, error) {
		e.pruneSeen()
		return e.SweepOnce(ctx)
	})
}

// every runs pass at each interval until ctx is done; did says what it did, for the log. A pass that fails is
// logged and tried again at the next tick.
func (e *Engine) every(ctx context.Context, interval time.Duration, did string, pass func(context.Context) (int, error)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := pass(ctx)
			if err != nil && ctx.Err() == nil {
				e.log.Error("background pass failed", "pass", did, "err", err)
			} else if n > 0 {
				e.log.Info(did, "count", n)
			}
		}
	}
}

// Ping reports whether Postgres answers within 2 seconds. It opens its own connection: waiting for one
// of the pool's would call a busy server unready.
func (e *Engine) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, e.pool.Config().ConnConfig)
	if pg := (*pgconn.PgError)(nil); errors.As(err, &pg) && pg.Code == "53300" {
		return nil // too_many_connections: up, and the pool already has its own
	} else if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	return conn.Ping(ctx)
}

func (e *Engine) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, e.pool, fn)
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (e *Engine) workflow(ctx context.Context, q querier, ns, name string, version int) (*spec.Workflow, error) {
	key := fmt.Sprintf("%s/%s@%d", ns, name, version)
	if w, ok := e.defs.Load(key); ok {
		return w.(*spec.Workflow), nil
	}
	var raw []byte
	err := q.QueryRow(ctx, `SELECT spec FROM workflow_definition WHERE namespace = $1 AND name = $2 AND version = $3`, ns, name, version).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("workflow %s@%d: %w", name, version, ErrNotFound)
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
