package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Large step outputs (an agent's research report) are stored once and referenced from the step's
// output as {"$blob": "<id>", "bytes": n}, so a claim, which carries every completed output to the
// worker, stays small. Workers and clients fetch a blob by id when they need it. Only this file
// touches the blob table, so moving blobs to S3/MinIO changes putBlob and GetBlob and nothing else.

// BlobThreshold is the output size above which a step's output is stored as a blob.
const BlobThreshold = 64 << 10

// putBlob stores data for execution x in the caller's transaction and returns the reference to
// store in its place.
func putBlob(ctx context.Context, tx pgx.Tx, x *execution, data json.RawMessage) (json.RawMessage, error) {
	var id string
	if err := tx.QueryRow(ctx, `INSERT INTO blob (execution_id, data, created_at) VALUES ($1, $2, coalesce($3::timestamptz, now())) RETURNING id`,
		x.id, data, x.now).Scan(&id); err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{"$blob": id, "bytes": len(data)})
}

// GetBlob returns a stored output by the id in its {"$blob": id} reference.
func (e *Engine) GetBlob(ctx context.Context, id string) (json.RawMessage, error) {
	var data json.RawMessage
	err := e.pool.QueryRow(ctx, `SELECT data FROM blob WHERE id = $1 AND EXISTS (SELECT 1 FROM workflow_execution x WHERE x.id = blob.execution_id AND x.namespace = $2)`, id, namespaceOf(ctx)).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("blob %s: %w", id, ErrNotFound)
	}
	return data, err
}
