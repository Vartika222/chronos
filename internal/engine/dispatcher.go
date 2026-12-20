package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	// Registry writes are throttled per worker, but a changed queue list is written at once.
	key := strings.Join(queues, ",")
	if last, ok := e.seen.Load(workerID); !ok || last.(seenWorker).queues != key || time.Since(last.(seenWorker).at) > registryThrottle {
		if _, err := e.pool.Exec(ctx, `
			INSERT INTO worker (id, queues, last_heartbeat) VALUES ($1, $2, coalesce($3::timestamptz, now()))
			ON CONFLICT (id) DO UPDATE SET queues = $2, last_heartbeat = excluded.last_heartbeat, status = 'ACTIVE'`, workerID, queues, e.now()); err != nil {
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

// leaseSQL leases the READY task chosen by its %s placeholder, records the attempt and reads the payload in
// a single statement (one round trip; a single statement is atomic, so the lease and attempt commit
// together). Params: worker, $2, lease TTL seconds, now.
const leaseSQL = `
	WITH c AS (
		UPDATE task SET status = 'LEASED', lease_owner = $1, lease_expires_at = coalesce($4::timestamptz, now()) + make_interval(secs => $3),
			attempt_deadline = CASE WHEN timeout_ms > 0 THEN coalesce($4::timestamptz, now()) + timeout_ms * interval '1 millisecond' END,
			fencing_token = fencing_token + 1, attempts = attempts + 1
		WHERE status = 'READY' AND id = (%s)
		RETURNING id, execution_id, step_execution_id, queue, fencing_token, attempts, lease_expires_at, available_at),
	a AS (
		INSERT INTO attempt (task_id, attempt_no, worker_id, fencing_token, started_at)
		SELECT id, attempts, $1, fencing_token, coalesce($4::timestamptz, now()) FROM c)
	SELECT c.id, c.execution_id, c.queue, c.fencing_token, c.attempts, c.lease_expires_at,
	       x.def_name, x.def_version, x.input, s.step_id,
	       extract(epoch FROM coalesce($4::timestamptz, now()) - c.available_at)::float8,
	       -- outputs of completed steps; they never change once written, so reading them here is safe
	       coalesce((SELECT jsonb_object_agg(d.step_id, d.output) FROM step_execution d
	                 WHERE d.execution_id = c.execution_id AND d.status = 'COMPLETED'), '{}'),
	       -- calls this step saved on earlier attempts, replayed instead of paid for again
	       coalesce((SELECT jsonb_object_agg(m.key, m.value) FROM step_memo m
	                 WHERE m.execution_id = c.execution_id AND m.step_id = s.step_id), '{}')
	FROM c JOIN step_execution s ON s.id = c.step_execution_id JOIN workflow_execution x ON x.id = c.execution_id`

var (
	// pickReadySQL picks the best READY task on the queues in $2, skipping rows other claims hold.
	// shortcut: queue = ANY($2) can't use the index order, so a multi-queue claim reads and sorts
	// that whole backlog; per-queue LATERAL scans fix that but lock each queue's head row, which can
	// strand a task another poller was woken for. claimLimited's pick has the same limit. Fix with a
	// (priority, available_at) index if multi-queue or provider-limited workers get busy queues.
	pickReadySQL = fmt.Sprintf(leaseSQL, `
		SELECT id FROM task
		WHERE status = 'READY' AND queue = ANY($2) AND available_at <= coalesce($4::timestamptz, now())
		ORDER BY priority DESC, available_at
		FOR UPDATE SKIP LOCKED LIMIT 1`)
	// pickOneQueueSQL is pickReadySQL for a worker on one queue (the usual case): an equality on
	// queue walks task_ready_idx in order and stops at the first unlocked row, whatever the backlog
	// (with ANY, every claim read and sorted the whole backlog: found by the phase 10 benchmark).
	pickOneQueueSQL = fmt.Sprintf(leaseSQL, `
		SELECT id FROM task
		WHERE status = 'READY' AND queue = ($2::text[])[1] AND available_at <= coalesce($4::timestamptz, now())
		ORDER BY priority DESC, available_at
		FOR UPDATE SKIP LOCKED LIMIT 1`)
	leaseByIDSQL = fmt.Sprintf(leaseSQL, `$2::bigint`) // the task the caller already locked
)

// claim leases one ready task, or returns nil if none is ready. With ProviderLimits set, a task
// whose provider already has its limit of leased tasks is left READY until one finishes.
func (e *Engine) claim(ctx context.Context, workerID string, queues []string) (*Task, error) {
	if len(e.ProviderLimits) == 0 {
		if len(queues) == 1 {
			return e.lease(ctx, e.pool, pickOneQueueSQL, workerID, queues)
		}
		return e.lease(ctx, e.pool, pickReadySQL, workerID, queues)
	}
	for range 3 { // a lost race for a provider's last slot just tries the next task
		t, err := e.claimLimited(ctx, workerID, queues)
		if !errors.Is(err, errProviderFull) {
			return t, err
		}
	}
	return nil, nil
}

var errProviderFull = errors.New("provider at its concurrency limit")

// claimLimited picks a task whose provider has a free slot, then re-counts that provider's leased
// tasks under a per-provider advisory lock, so concurrent claims on any server can't overshoot it.
func (e *Engine) claimLimited(ctx context.Context, workerID string, queues []string) (t *Task, err error) {
	limited := make([]string, 0, len(e.ProviderLimits))
	for p := range e.ProviderLimits {
		limited = append(limited, p)
	}
	err = pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT provider, count(*) FROM task WHERE status = 'LEASED' AND provider = ANY($1) GROUP BY provider`, limited)
		if err != nil {
			return err
		}
		full := []string{}
		var p string
		var n int
		if _, err := pgx.ForEachRow(rows, []any{&p, &n}, func() error {
			if n >= e.ProviderLimits[p] {
				full = append(full, p)
			}
			return nil
		}); err != nil {
			return err
		}
		var id int64
		var provider *string
		err = tx.QueryRow(ctx, `
			SELECT id, provider FROM task
			WHERE status = 'READY' AND queue = ANY($1) AND available_at <= coalesce($2::timestamptz, now())
			  AND (provider IS NULL OR provider <> ALL($3))
			ORDER BY priority DESC, available_at
			FOR UPDATE SKIP LOCKED LIMIT 1`, queues, e.now(), full).Scan(&id, &provider)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		if limit, ok := e.ProviderLimits[deref(provider)]; ok {
			// Held to commit; a claim that took a slot has committed before the next one counts.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('chronos.provider:' || $1, 0))`, *provider); err != nil {
				return err
			}
			if n, err := e.leasedCount(ctx, tx, *provider); err != nil {
				return err
			} else if n >= limit {
				return errProviderFull
			}
		}
		t, err = e.lease(ctx, tx, leaseByIDSQL, workerID, id)
		return err
	})
	return t, err
}

func (e *Engine) leasedCount(ctx context.Context, tx pgx.Tx, provider string) (n int, err error) {
	err = tx.QueryRow(ctx, `SELECT count(*) FROM task WHERE status = 'LEASED' AND provider = $1`, provider).Scan(&n)
	return n, err
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// lease runs one of the lease statements; pick is its $2 (the queues, or the chosen task id).
func (e *Engine) lease(ctx context.Context, q queryer, sql, workerID string, pick any) (*Task, error) {
	t := &Task{}
	var name string
	var version int
	var waited float64
	err := q.QueryRow(ctx, sql, workerID, pick, e.LeaseTTL.Seconds(), e.now()).
		Scan(&t.ID, &t.ExecutionID, &t.Queue, &t.FencingToken, &t.Attempt, &t.LeaseExpiresAt, &name, &version, &t.Input, &t.StepID, &waited, &t.Results, &t.Memo)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	e.metrics.claimWait.Observe(max(waited, 0)) // shortcut: a claim inside a transaction that later rolls back is still counted
	// The lease is committed (or commits with the caller's transaction); if this lookup fails, the
	// lease simply expires and the task is retried.
	wf, err := e.workflow(ctx, e.pool, name, version)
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
	return t, nil
}

// Heartbeat extends a lease. ErrStaleToken means the lease was lost and the worker should abandon the task.
func (e *Engine) Heartbeat(ctx context.Context, taskID, token int64) (time.Time, error) {
	var exp time.Time
	err := e.pool.QueryRow(ctx, `
		WITH t AS (
			UPDATE task SET lease_expires_at = coalesce($4::timestamptz, now()) + make_interval(secs => $3)
			WHERE id = $1 AND fencing_token = $2 AND status = 'LEASED'
			RETURNING lease_expires_at, lease_owner),
		w AS (UPDATE worker SET last_heartbeat = coalesce($4::timestamptz, now()) WHERE id = (SELECT lease_owner FROM t))
		SELECT lease_expires_at FROM t`, taskID, token, e.LeaseTTL.Seconds(), e.now()).Scan(&exp)
	if errors.Is(err, pgx.ErrNoRows) {
		e.metrics.stale.WithLabelValues("heartbeat").Inc()
		return exp, ErrStaleToken
	}
	return exp, err
}
