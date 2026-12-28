package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// An Idempotent request is a Transition done at most once per key: its record commits with the
// change, and a repeat gets the first request's answer. Start (by a client or a schedule), Signal and Retry are
// the only ones; a worker's report is protected by its fencing token instead.

// requestKey names a request's record. The zero value means the caller gave no key.
type requestKey struct {
	name string
	run  any // the existing run the request is about; a caller who can't see it can't see the record
}

// startKey keeps a client's key inside its namespace, away from the engine's own names below.
func startKey(ns, key string) requestKey {
	switch {
	case key == "":
		return requestKey{}
	case strings.HasPrefix(key, "signal:") || strings.HasPrefix(key, "chronos:"):
		return requestKey{name: ns + "/" + key}
	}
	return requestKey{name: scoped(ns, key)}
}

func signalKey(run, key string) requestKey {
	if key == "" {
		return requestKey{}
	}
	return requestKey{name: "signal:" + run + ":" + key, run: run}
}

func retryKey(run string) requestKey { return requestKey{name: "chronos:retry:" + run, run: run} }

// scheduleKey names the start a schedule owes for one of its times.
func scheduleKey(ns string, s *Schedule) requestKey {
	return requestKey{name: fmt.Sprintf("chronos:schedule:%s/%s:%d", ns, s.Name, s.NextAt.Unix())}
}

// once runs a Transition unless key's record exists, and returns the id of the run it changed, or that
// the first request with this key changed. request is what must match on a repeat: ErrConflict if not.
func (e *Engine) once(ctx context.Context, key requestKey, request []byte, lock lockFn, change func(*txn, *execution) error) (string, error) {
	h := sha256.Sum256(request)
	hash := hex.EncodeToString(h[:])
	if id, found, err := e.answered(ctx, key, hash); found || err != nil {
		return id, err
	}
	var id string
	err := e.transition(ctx, lock, func(tx *txn, x *execution, _ *taskRow) error {
		id = x.id
		if err := change(tx, x); err != nil || key.name == "" {
			return err
		}
		tx.Queue(`INSERT INTO idempotency_record (key, request_hash, response) VALUES ($1, $2, $3)`,
			key.name, hash, map[string]string{"id": id})
		return nil
	})
	if err == nil {
		return id, nil
	}
	// Whatever went wrong, the request may be done: a concurrent copy committed first (and took the key,
	// the last quota slot, or ended the run), or this commit's confirmation was lost.
	if id, found, again := e.answered(ctx, key, hash); found {
		return id, again
	}
	return "", err
}

// answered looks up the answer already given to key's request.
func (e *Engine) answered(ctx context.Context, key requestKey, hash string) (id string, found bool, err error) {
	if key.name == "" {
		return "", false, nil
	}
	var prev string
	err = e.pool.QueryRow(ctx, `
		SELECT request_hash, coalesce(response->>'id', '') FROM idempotency_record
		WHERE key = $1 AND ($2::uuid IS NULL OR EXISTS (SELECT 1 FROM workflow_execution x WHERE x.id = $2 AND x.namespace = $3))`,
		key.name, key.run, namespaceOf(ctx)).Scan(&prev, &id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	} else if err != nil {
		return "", false, err
	}
	if prev != hash {
		return "", true, fmt.Errorf("%w: idempotency key reused with a different request", ErrConflict)
	}
	return id, true, nil
}
