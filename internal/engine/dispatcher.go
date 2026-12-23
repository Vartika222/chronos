package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// Task is what a worker receives: one attempt at one step, valid while it holds the lease.
type Task struct {
	ID             int64                      `json:"id"`
	FencingToken   int64                      `json:"fencing_token"`
	ExecutionID    string                     `json:"execution_id"`
	StepID         string                     `json:"step_id"`
	Queue          string                     `json:"queue"`
	Activity       string                     `json:"activity"`
	Attempt        int                        `json:"attempt"`
	IdempotencyKey string                     `json:"idempotency_key"`       // stable across retries of this step; a compensation gets its step's key
	Compensates    string                     `json:"compensates,omitempty"` // set on a compensation task: the step to undo
	Input          json.RawMessage            `json:"input"`                 // the workflow's input
	Results        map[string]json.RawMessage `json:"results"`               // outputs of completed steps
	Memo           map[string]json.RawMessage `json:"memo,omitempty"`        // calls this step saved on earlier attempts (SaveMemo)
	LeaseExpiresAt time.Time                  `json:"lease_expires_at"`
}

const registryThrottle = 5 * time.Second

type seenWorker struct {
	at     time.Time
	queues string
}

// pruneSeen drops throttle entries past the window, so ephemeral worker ids don't accumulate.
func (e *Engine) pruneSeen() {
	e.seen.Range(func(k, v any) bool {
		if time.Since(v.(seenWorker).at) > registryThrottle {
			e.seen.Delete(k)
		}
		return true
	})
}

// Poll claims a ready task from one of queues, waiting up to wait for one. Returns nil, nil on timeout.
func (e *Engine) Poll(ctx context.Context, workerID string, queues []string, wait time.Duration) (*Task, error) {
	if workerID == "" || len(queues) == 0 {
		return nil, fmt.Errorf("%w: worker_id and queues are required", ErrInvalid)
	}
	ns := namespaceOf(ctx)
	workerID = scoped(ns, workerID)
	queues = slices.Clone(queues)
	for i, q := range queues {
		if !spec.ValidID(q) { // also keeps a caller from naming another tenant's "namespace/queue"
			return nil, fmt.Errorf("%w: invalid queue name %q", ErrInvalid, q)
		}
		queues[i] = scoped(ns, q)
	}
	// Registry writes are throttled per worker, but a changed queue list is written at once.
	key := strings.Join(queues, ",")
	if last, ok := e.seen.Load(workerID); !ok || last.(seenWorker).queues != key || time.Since(last.(seenWorker).at) > registryThrottle {
		if _, err := e.pool.Exec(ctx, `
			INSERT INTO worker (id, queues, last_heartbeat, namespace) VALUES ($1, $2, coalesce($3::timestamptz, now()), $4)
			ON CONFLICT (id) DO UPDATE SET queues = $2, last_heartbeat = excluded.last_heartbeat, status = 'ACTIVE'`, workerID, queues, e.now(), ns); err != nil {
			return nil, err
		}
		e.seen.Store(workerID, seenWorker{at: time.Now(), queues: key})
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	wokenFor := "" // queue of the wake-up this poller consumed, if any
	for {
		woken := e.waiters.add(queues) // registered before the claim so a wake-up in between isn't missed
		t, err := e.claim(ctx, workerID, queues)
		if err != nil || t != nil {
			e.waiters.forget(queues, woken)
			if t != nil && wokenFor != "" && t.Queue != wokenFor {
				e.waiters.wake(wokenFor, 1) // we took a task from another queue; the one we were woken for still waits
			}
			if t != nil {
				t.Queue = unscoped(ns, t.Queue)
			}
			return t, err
		}
		wokenFor = ""
		stop := false
		select {
		case wokenFor = <-woken: // a task was made ready on one of our queues: claim again
		case <-time.After(e.PollRecheck):
		case <-ctx.Done():
			stop, err = true, ctx.Err()
		case <-deadline.C:
			stop = true
		}
		// Always unregister: woken may still be listed on our other queues, and a wake-up landing
		// there after this point must be passed on, not lost.
		e.waiters.forget(queues, woken)
		if stop {
			return nil, err
		}
	}
}

// claimSQL leases the best READY tasks on the queues matched by its %s placeholder, one for each worker in $1
// (fewer if fewer are ready), skipping rows other claims hold and tasks of the providers in $5; it records the
// attempts and reads the payloads in a single statement (one round trip; a single statement is atomic, so
// leases and attempts commit together). n is the place in $1 of the worker that got the task.
// Params: workers, queues, lease TTL seconds, now, providers at their limit.
//
// The ids go through an array, not a join: Postgres can't know the LIMIT when it plans, and would guess a
// tenth of the table and scan it.
const claimSQL = `
	WITH p AS MATERIALIZED (
		SELECT array_agg(id) AS ids FROM (
			SELECT id FROM task
			WHERE status = 'READY' AND %s AND available_at <= coalesce($4::timestamptz, now())
			  AND (provider IS NULL OR provider <> ALL($5::text[]))
			ORDER BY priority DESC, available_at
			FOR UPDATE SKIP LOCKED LIMIT cardinality($1::text[])) best),
	c AS (
		UPDATE task SET status = 'LEASED', lease_owner = ($1::text[])[array_position((SELECT ids FROM p), id)],
			lease_expires_at = coalesce($4::timestamptz, now()) + make_interval(secs => $3),
			attempt_deadline = CASE WHEN timeout_ms > 0 THEN coalesce($4::timestamptz, now()) + timeout_ms * interval '1 millisecond' END,
			fencing_token = fencing_token + 1, attempts = attempts + 1
		WHERE id = ANY((SELECT ids FROM p)::bigint[])
		RETURNING id, execution_id, step_execution_id, queue, fencing_token, attempts, lease_owner, lease_expires_at, available_at, provider,
			array_position((SELECT ids FROM p), id) AS n),
	a AS (
		INSERT INTO attempt (task_id, attempt_no, worker_id, fencing_token, started_at)
		SELECT id, attempts, lease_owner, fencing_token, coalesce($4::timestamptz, now()) FROM c)
	SELECT c.n, c.id, c.execution_id, c.queue, c.fencing_token, c.attempts, c.lease_expires_at,
	       x.namespace, x.def_name, x.def_version, x.input, s.step_id, coalesce(c.provider, ''),
	       extract(epoch FROM coalesce($4::timestamptz, now()) - c.available_at)::float8,
	       -- outputs of completed steps; they never change once written, so reading them here is safe
	       coalesce((SELECT jsonb_object_agg(d.step_id, d.output) FROM step_execution d
	                 WHERE d.execution_id = c.execution_id AND d.status = 'COMPLETED'), '{}'),
	       -- calls this step saved on earlier attempts, replayed instead of paid for again
	       coalesce((SELECT jsonb_object_agg(m.key, m.value) FROM step_memo m
	                 WHERE m.execution_id = c.execution_id AND m.step_id = s.step_id), '{}')
	FROM c JOIN step_execution s ON s.id = c.step_execution_id JOIN workflow_execution x ON x.id = c.execution_id`

var (
	// For a worker on one queue (the usual case): an equality on queue walks task_ready_idx in order
	// and stops at the first unlocked row it may take, whatever the backlog (with ANY, every claim read
	// and sorted the whole backlog: found by the phase 10 benchmark).
	// shortcut: a backlog of a provider at its limit is still stepped over row by row; index the provider
	// if such backlogs grow long.
	claimOneQueueSQL = fmt.Sprintf(claimSQL, `queue = ($2::text[])[1]`)
	// shortcut: queue = ANY($2) can't use the index order, so a multi-queue claim reads and sorts
	// that whole backlog; per-queue LATERAL scans fix that but lock each queue's head row, which can
	// strand a task another poller was woken for. Fix with a (priority, available_at) index if
	// multi-queue workers get busy queues.
	claimAnyQueueSQL = fmt.Sprintf(claimSQL, `queue = ANY($2)`)
)

// claim leases one ready task, or returns nil if none is ready. With ProviderLimits set, a task whose
// provider already has its limit of leased tasks in the caller's namespace is left READY until one finishes.
func (e *Engine) claim(ctx context.Context, workerID string, queues []string) (*Task, error) {
	var l leased
	var err error
	if len(e.ProviderLimits) == 0 {
		l, err = e.claimTogether(ctx, workerID, queues)
	} else {
		for range 3 { // a lost race for a provider's last slot just tries the next task
			l, err = e.leaseWithinLimits(ctx, workerID, queues)
			if !errors.Is(err, errProviderFull) {
				break
			}
		}
	}
	if errors.Is(err, errProviderFull) {
		return nil, nil
	} else if err != nil || l.task == nil {
		return nil, err
	}
	e.metrics.claimWait.Observe(max(l.waited, 0))
	return l.task, nil
}

// claimBatch caps the claims one statement makes, so a batch stays a short transaction.
const claimBatch = 64

// claimGroup is the pollers of one list of queues that are waiting for the claim in progress to end.
type claimGroup struct{ waiting []*claimer }

type claimer struct {
	ctx      context.Context
	workerID string
	done     chan struct{} // closed once leased and err are set
	leased   leased
	err      error
}

// claimTogether claims a task along with every other poller of the same queues on this server. The first
// claims at once; those that arrive meanwhile share the next claim. Each claim is a commit, and commits
// are what a busy database runs out of first.
func (e *Engine) claimTogether(ctx context.Context, workerID string, queues []string) (leased, error) {
	c := &claimer{ctx: ctx, workerID: workerID, done: make(chan struct{})}
	key := strings.Join(queues, ",") // queue names are scoped, so tenants never share a group
	e.claimMu.Lock()
	g, busy := e.claiming[key]
	if !busy {
		g = &claimGroup{}
		e.claiming[key] = g
	}
	g.waiting = append(g.waiting, c)
	e.claimMu.Unlock()
	if !busy {
		go e.claimFor(key, g, queues)
	}
	select {
	case <-c.done:
		return c.leased, c.err
	case <-ctx.Done(): // if a claim was under way for it, the task's lease runs out, as when a response is lost
		return leased{}, ctx.Err()
	}
}

// claimFor claims for g's pollers until none is waiting.
func (e *Engine) claimFor(key string, g *claimGroup, queues []string) {
	for {
		e.claimMu.Lock()
		if len(g.waiting) == 0 {
			delete(e.claiming, key)
			e.claimMu.Unlock()
			return
		}
		batch := g.waiting[:min(len(g.waiting), claimBatch)]
		g.waiting = g.waiting[len(batch):]
		e.claimMu.Unlock()

		batch = slices.DeleteFunc(batch, func(c *claimer) bool { return c.ctx.Err() != nil }) // nobody to give a task to
		if len(batch) == 0 {
			continue
		}
		workers := make([]string, len(batch))
		for i, c := range batch {
			workers[i] = c.workerID
		}
		ctx, cancel := context.WithTimeout(context.Background(), e.PassTimeout) // one poller leaving must not fail the others
		got, err := e.lease(ctx, e.pool, workers, queues, []string{})
		cancel()
		for i, c := range batch {
			if c.err = err; err == nil {
				c.leased = got[i]
			}
			close(c.done)
		}
	}
}

var errProviderFull = errors.New("provider at its concurrency limit")

// leaseWithinLimits leases a task whose provider has a free slot. It then re-counts that provider's leased
// tasks, this one included, under an advisory lock per namespace and provider, and undoes the lease if
// it was one too many, so concurrent claims on any server can't overshoot the limit.
func (e *Engine) leaseWithinLimits(ctx context.Context, workerID string, queues []string) (l leased, err error) {
	ns := namespaceOf(ctx) // the namespace of every queue polled
	limited := slices.Collect(maps.Keys(e.ProviderLimits))
	err = pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		held, err := leasedPerProvider(ctx, tx, ns, limited)
		if err != nil {
			return err
		}
		full := []string{}
		for p, n := range held {
			if n >= e.ProviderLimits[p] {
				full = append(full, p)
			}
		}
		got, err := e.lease(ctx, tx, []string{workerID}, queues, full)
		if err != nil || got[0].task == nil {
			return err
		}
		l = got[0]
		limit, ok := e.ProviderLimits[l.provider]
		if !ok {
			return nil
		}
		// Held to commit; a claim that took a slot has committed before the next one counts.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('chronos.provider:' || $1, 0))`, ns+"/"+l.provider); err != nil {
			return err
		}
		if held, err = leasedPerProvider(ctx, tx, ns, []string{l.provider}); err != nil {
			return err
		} else if held[l.provider] > limit {
			return errProviderFull
		}
		return nil
	})
	return l, err
}

func leasedPerProvider(ctx context.Context, tx pgx.Tx, ns string, providers []string) (map[string]int, error) {
	rows, err := tx.Query(ctx, `SELECT t.provider, count(*) FROM task t JOIN workflow_execution x ON x.id = t.execution_id
		WHERE t.status = 'LEASED' AND t.provider = ANY($1) AND x.namespace = $2 GROUP BY t.provider`, providers, ns)
	if err != nil {
		return nil, err
	}
	leased := map[string]int{}
	var p string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&p, &n}, func() error { leased[p] = n; return nil })
	return leased, err
}

// leased is what a claim got for one worker: a task, its provider and how long it was ready; no task if none was left.
type leased struct {
	task     *Task
	provider string
	waited   float64
}

// lease runs the claim on q for workers, leaving out the providers in full. It returns one result per worker.
func (e *Engine) lease(ctx context.Context, q querier, workers, queues, full []string) ([]leased, error) {
	sql := claimAnyQueueSQL
	if len(queues) == 1 {
		sql = claimOneQueueSQL
	}
	type def struct {
		ns, name string
		version  int
	}
	got, defs := make([]leased, len(workers)), make([]def, len(workers))
	rows, err := q.Query(ctx, sql, workers, queues, e.LeaseTTL.Seconds(), e.now(), full)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var n int
		var l leased
		var d def
		t := &Task{}
		if err := rows.Scan(&n, &t.ID, &t.ExecutionID, &t.Queue, &t.FencingToken, &t.Attempt, &t.LeaseExpiresAt, &d.ns, &d.name, &d.version,
			&t.Input, &t.StepID, &l.provider, &l.waited, &t.Results, &t.Memo); err != nil {
			return nil, err
		}
		l.task = t
		got[n-1], defs[n-1] = l, d
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, l := range got {
		t := l.task
		if t == nil {
			continue
		}
		// On q, never a second connection: with every connection claiming, each would wait for another's.
		// If this fails, the lease is rolled back with q's transaction, or simply expires.
		wf, err := e.workflow(ctx, q, defs[i].ns, defs[i].name, defs[i].version)
		if err != nil {
			return nil, err
		}
		if orig, ok := strings.CutSuffix(t.StepID, spec.CompensationSuffix); ok {
			t.Compensates, t.Activity = orig, wf.Step(orig).Compensate
			t.IdempotencyKey = t.ExecutionID + ":" + orig // so the undo can find what the step did (e.g. refund that charge)
		} else {
			t.Activity = wf.Step(t.StepID).ActivityName()
			t.IdempotencyKey = t.ExecutionID + ":" + t.StepID
		}
	}
	return got, nil
}

// Heartbeat extends a lease. ErrStaleToken means the lease was lost and the worker should abandon the task.
func (e *Engine) Heartbeat(ctx context.Context, taskID, token int64) (time.Time, error) {
	var exp time.Time
	err := e.pool.QueryRow(ctx, `
		WITH t AS (
			UPDATE task SET lease_expires_at = coalesce($5::timestamptz, now()) + make_interval(secs => $4)
			WHERE `+heldTaskSQL+`
			RETURNING lease_expires_at, lease_owner),
		w AS (UPDATE worker SET last_heartbeat = coalesce($5::timestamptz, now()) WHERE id = (SELECT lease_owner FROM t))
		SELECT lease_expires_at FROM t`, taskID, token, namespaceOf(ctx), e.LeaseTTL.Seconds(), e.now()).Scan(&exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return exp, e.notHeld(ctx, taskID, "heartbeat")
	}
	return exp, err
}
