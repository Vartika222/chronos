package engine

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

// Tenancy. A caller acts in one namespace, carried by its context: it sees and changes only that
// namespace's definitions, runs, tasks, blobs and workers; anything else is ErrNotFound. A context
// that names none acts in DefaultNamespace, so forgetting to name one can't open up every tenant.
//
// How each kind of access is confined:
//   - a change to a run: lockExecution (transition.go)
//   - reading what belongs to a run: visibleRun first, then plain queries by run id
//   - a worker's call about a task it holds: heldTaskSQL in the statement, notHeld if it matched nothing
//   - a run, blob or idempotency record by its own id, and lists: namespace = namespaceOf(ctx) in the query
//
// Only the engine's background work (sweeper, timers) reaches every tenant, through everyNamespace.
// TestEveryMethodKeepsToItsTenant calls every Engine method as an outsider.
//
// Queues are kept apart by name instead: a tenant's queue q is stored as "namespace/q", so claims,
// wake-ups and the claim index work on one string, whoever the tenant is. Names can't contain "/".

// DefaultNamespace is used by the operator's key, and by everyone when auth is off.
const DefaultNamespace = "default"

// ErrQuota: the tenant has as many open runs as its quota allows.
var ErrQuota = errors.New("quota exceeded")

type namespaceKey struct{}

type access struct {
	ns    string
	every bool
}

// WithNamespace returns a context that acts in ns.
func WithNamespace(ctx context.Context, ns string) context.Context {
	return context.WithValue(ctx, namespaceKey{}, access{ns: ns})
}

// everyNamespace returns a context whose changes may touch any tenant's run (lockExecution).
func everyNamespace(ctx context.Context) context.Context {
	return context.WithValue(ctx, namespaceKey{}, access{every: true})
}

// namespaceOf is the namespace ctx acts in.
func namespaceOf(ctx context.Context) string {
	a, _ := ctx.Value(namespaceKey{}).(access)
	return cmp.Or(a.ns, DefaultNamespace)
}

// visibleRun fails with ErrNotFound unless the run exists in the caller's namespace.
func (e *Engine) visibleRun(ctx context.Context, id string) error {
	var one int
	err := e.pool.QueryRow(ctx, `SELECT 1 FROM workflow_execution WHERE id = $1 AND namespace = $2`, id, namespaceOf(ctx)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// heldTaskSQL matches task $1 if it is leased under token $2 and belongs to namespace $3. It is a condition
// inside the worker calls' own statements because heartbeats are frequent: no extra query when it holds.
const heldTaskSQL = `task.id = $1 AND task.fencing_token = $2 AND task.status = 'LEASED'
	AND EXISTS (SELECT 1 FROM workflow_execution x WHERE x.id = task.execution_id AND x.namespace = $3)`

// notHeld says why heldTaskSQL matched nothing: ErrNotFound if the caller has no such task, otherwise
// ErrStaleToken, counted as a stale report of this kind.
func (e *Engine) notHeld(ctx context.Context, taskID int64, kind string) error {
	var run string
	err := e.pool.QueryRow(ctx, `SELECT execution_id FROM task WHERE id = $1`, taskID).Scan(&run)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if err := e.visibleRun(ctx, run); err != nil {
		return err
	}
	e.metrics.stale.WithLabelValues(kind).Inc()
	return ErrStaleToken
}

// scoped is how a name (queue, worker id, idempotency key) of ns is stored in tables all tenants share.
// The default namespace's names stay as they are, unless they contain a "/" (keys and worker ids are
// free text) and so could be mistaken for a tenant's.
func scoped(ns, name string) string {
	if ns == DefaultNamespace && !strings.Contains(name, "/") {
		return name
	}
	return ns + "/" + name
}

func unscoped(ns, name string) string { return strings.TrimPrefix(name, ns+"/") }

// CreateKey creates an API key for ns (and the tenant, if new). The key is returned only here.
func (e *Engine) CreateKey(ctx context.Context, ns string) (id, key string, err error) {
	if !spec.ValidID(ns) {
		return "", "", fmt.Errorf("%w: invalid namespace %q", ErrInvalid, ns)
	}
	id, key = strings.ToLower(rand.Text()[:10]), "chr_"+rand.Text()
	hash := sha256.Sum256([]byte(key)) // a fast hash is enough: the key is 130 random bits, not a password
	_, err = e.pool.Exec(ctx, `
		WITH t AS (INSERT INTO tenant (namespace) VALUES ($1) ON CONFLICT DO NOTHING)
		INSERT INTO api_key (id, hash, namespace) VALUES ($2, $3, $1)`, ns, id, hash[:])
	return id, key, err
}

// RevokeKey stops a key from working, within keyCacheTTL on servers that have used it.
func (e *Engine) RevokeKey(ctx context.Context, id string) error {
	tag, err := e.pool.Exec(ctx, `UPDATE api_key SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL`, id)
	if err == nil && tag.RowsAffected() == 0 {
		return fmt.Errorf("api key %s: %w", id, ErrNotFound)
	}
	return err
}

// SetQuota limits how many runs a tenant may have open (RUNNING or COMPENSATING) at once; 0 removes the limit.
func (e *Engine) SetQuota(ctx context.Context, ns string, maxOpenRuns int) error {
	if maxOpenRuns < 0 {
		return fmt.Errorf("%w: quota must not be negative", ErrInvalid)
	}
	tag, err := e.pool.Exec(ctx, `UPDATE tenant SET max_open_runs = nullif($2, 0) WHERE namespace = $1`, ns, maxOpenRuns)
	if err == nil && tag.RowsAffected() == 0 {
		return fmt.Errorf("tenant %s: %w", ns, ErrNotFound)
	}
	return err
}

// keyCacheTTL bounds how long a revoked key keeps working; it saves a query on every API call.
const keyCacheTTL = 30 * time.Second

// maxKeyLookups is how many connections looking up keys may use at once, so a flood of wrong keys
// can't take the pool from real work.
const maxKeyLookups = 4

type cachedKey struct {
	ns string
	at time.Time
}

// Authenticate returns the namespace an API key belongs to, or ErrNotFound for an unknown or revoked key.
func (e *Engine) Authenticate(ctx context.Context, key string) (string, error) {
	if !strings.HasPrefix(key, "chr_") || len(key) < 30 || len(key) > 64 { // can't be one of CreateKey's
		return "", ErrNotFound
	}
	hash := sha256.Sum256([]byte(key))
	if c, ok := e.keys.Load(hash); ok && time.Since(c.(cachedKey).at) < keyCacheTTL {
		return c.(cachedKey).ns, nil
	}
	select {
	case e.auth <- struct{}{}:
		defer func() { <-e.auth }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	var ns string
	err := e.pool.QueryRow(ctx, `SELECT namespace FROM api_key WHERE hash = $1 AND revoked_at IS NULL`, hash[:]).Scan(&ns)
	if errors.Is(err, pgx.ErrNoRows) {
		e.keys.Delete(hash)
		return "", ErrNotFound
	} else if err != nil {
		return "", err
	}
	e.keys.Store(hash, cachedKey{ns, time.Now()}) // only keys that exist, so guesses can't fill the cache
	return ns, nil
}

// checkQuota fails with ErrQuota if ns can't open another run. It locks the tenant row until commit,
// so concurrent starts can't both take the last slot; tenants without a quota take no lock.
func checkQuota(ctx context.Context, tx pgx.Tx, ns string) error {
	var limit int
	err := tx.QueryRow(ctx, `SELECT max_open_runs FROM tenant WHERE namespace = $1 AND max_open_runs IS NOT NULL FOR UPDATE`, ns).Scan(&limit)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	} else if err != nil {
		return err
	}
	var open int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM workflow_execution
		WHERE namespace = $1 AND status IN ('RUNNING', 'COMPENSATING') LIMIT $2) o`, ns, limit).Scan(&open); err != nil {
		return err
	}
	if open >= limit {
		return fmt.Errorf("%w: %d runs are open, the most this tenant may have", ErrQuota, open)
	}
	return nil
}
