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

// claimSQL picks the best READY task on the queues matched by its %s placeholder, skipping rows other
// claims hold and tasks of the providers in $5; it leases the task, records the attempt and reads the
// payload in a single statement (one round trip; a single statement is atomic, so the lease and attempt
// commit together). Params: worker, queues, lease TTL seconds, now, providers at their limit.
const claimSQL = `
	WITH c AS (
		UPDATE task SET status = 'LEASED', lease_owner = $1, lease_expires_at = coalesce($4::timestamptz, now()) + make_interval(secs => $3),
			attempt_deadline = CASE WHEN timeout_ms > 0 THEN coalesce($4::timestamptz, now()) + timeout_ms * interval '1 millisecond' END,
			fencing_token = fencing_token + 1, attempts = attempts + 1
		WHERE status = 'READY' AND id = (
			SELECT id FROM task
			WHERE status = 'READY' AND %s AND available_at <= coalesce($4::timestamptz, now())
			  AND (provider IS NULL OR provider <> ALL($5::text[]))
			ORDER BY priority DESC, available_at
			FOR UPDATE SKIP LOCKED LIMIT 1)
		RETURNING id, execution_id, step_execution_id, queue, fencing_token, attempts, lease_expires_at, available_at, provider),
	a AS (
		INSERT INTO attempt (task_id, attempt_no, worker_id, fencing_token, started_at)
		SELECT id, attempts, $1, fencing_token, coalesce($4::timestamptz, now()) FROM c)
	SELECT c.id, c.execution_id, c.queue, c.fencing_token, c.attempts, c.lease_expires_at,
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
func (e *Engine) claim(ctx context.Context, workerID string, queues []string) (t *Task, err error) {
	var waited float64
	if len(e.ProviderLimits) == 0 {
		t, _, waited, err = e.lease(ctx, e.pool, workerID, queues, []string{})
	} else {
		for range 3 { // a lost race for a provider's last slot just tries the next task
			t, waited, err = e.leaseWithinLimits(ctx, workerID, queues)
			if !errors.Is(err, errProviderFull) {
				break
			}
		}
	}
	if errors.Is(err, errProviderFull) {
		return nil, nil
	} else if err != nil || t == nil {
		return nil, err
	}
	e.metrics.claimWait.Observe(max(waited, 0))
	return t, nil
}

var errProviderFull = errors.New("provider at its concurrency limit")

// leaseWithinLimits leases a task whose provider has a free slot. It then re-counts that provider's leased
// tasks, this one included, under an advisory lock per namespace and provider, and undoes the lease if
// it was one too many, so concurrent claims on any server can't overshoot the limit.
func (e *Engine) leaseWithinLimits(ctx context.Context, workerID string, queues []string) (t *Task, waited float64, err error) {
	ns := namespaceOf(ctx) // the namespace of every queue polled
	limited := slices.Collect(maps.Keys(e.ProviderLimits))
	err = pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		leased, err := leasedPerProvider(ctx, tx, ns, limited)
		if err != nil {
			return err
		}
		full := []string{}
		for p, n := range leased {
			if n >= e.ProviderLimits[p] {
				full = append(full, p)
			}
		}
		var provider string
		if t, provider, waited, err = e.lease(ctx, tx, workerID, queues, full); err != nil || t == nil {
			return err
		}
		limit, ok := e.ProviderLimits[provider]
		if !ok {
			return nil
		}
		// Held to commit; a claim that took a slot has committed before the next one counts.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('chronos.provider:' || $1, 0))`, ns+"/"+provider); err != nil {
			return err
		}
		if leased, err = leasedPerProvider(ctx, tx, ns, []string{provider}); err != nil {
			return err
		} else if leased[provider] > limit {
			return errProviderFull
		}
		return nil
	})
	return t, waited, err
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

// lease runs the claim on q, leaving out the providers in full. It returns nil if no task is ready, or
// else the task, its provider and how long it was ready.
func (e *Engine) lease(ctx context.Context, q queryer, workerID string, queues, full []string) (t *Task, provider string, waited float64, err error) {
	sql := claimAnyQueueSQL
	if len(queues) == 1 {
		sql = claimOneQueueSQL
	}
	t = &Task{}
	var ns, name string
	var version int
	err = q.QueryRow(ctx, sql, workerID, queues, e.LeaseTTL.Seconds(), e.now(), full).
		Scan(&t.ID, &t.ExecutionID, &t.Queue, &t.FencingToken, &t.Attempt, &t.LeaseExpiresAt, &ns, &name, &version, &t.Input, &t.StepID, &provider, &waited, &t.Results, &t.Memo)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", 0, nil
	} else if err != nil {
		return nil, "", 0, err
	}
	// On q, never a second connection: with every connection claiming, each would wait for another's.
	// If this fails, the lease is rolled back with q's transaction, or simply expires.
	wf, err := e.workflow(ctx, q, ns, name, version)
	if err != nil {
		return nil, "", 0, err
	}
	if orig, ok := strings.CutSuffix(t.StepID, spec.CompensationSuffix); ok {
		t.Compensates, t.Activity = orig, wf.Step(orig).Compensate
		t.IdempotencyKey = t.ExecutionID + ":" + orig // so the undo can find what the step did (e.g. refund that charge)
	} else {
		t.Activity = wf.Step(t.StepID).ActivityName()
		t.IdempotencyKey = t.ExecutionID + ":" + t.StepID
	}
	return t, provider, waited, nil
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
