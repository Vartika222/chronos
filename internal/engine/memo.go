package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Saved calls. An agent step makes a varying number of expensive calls (LLM requests) inside one
// attempt. Its worker saves each result under a key that is the same on every attempt ("llm-3"),
// and a retry of the step receives them in Task.Memo, so a worker killed mid-run costs only the
// call it was in. Saving is not a Transition: it changes no execution or step status.

// Usage is what one call cost. An execution's usage adds up the calls its steps saved, including
// those of attempts that died before reporting.
type Usage struct {
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CostUSD      float64 `json:"cost_usd"`
	Model        string  `json:"model,omitempty"` // the model one call used; empty in totals
	Calls        int     `json:"calls,omitempty"` // in an execution's total: how many calls were saved
}

const (
	maxMemoKey = 256
	maxModel   = 128
)

// SaveMemo saves value, and what the call cost, under key for the step whose lease the caller
// holds. The first save of a key wins: it returns the saved value, which is value unless the key
// was saved before (a retried request). ErrStaleToken if the lease is lost.
func (e *Engine) SaveMemo(ctx context.Context, taskID, token int64, key string, value json.RawMessage, u Usage) (json.RawMessage, error) {
	switch {
	case key == "" || len(key) > maxMemoKey:
		return nil, fmt.Errorf("%w: key must be 1 to %d bytes", ErrInvalid, maxMemoKey)
	case len(value) == 0 || !json.Valid(value):
		return nil, fmt.Errorf("%w: value must be JSON", ErrInvalid)
	case u.InputTokens < 0 || u.OutputTokens < 0 || u.CostUSD < 0:
		return nil, fmt.Errorf("%w: usage must not be negative", ErrInvalid)
	case len(u.Model) > maxModel: // it becomes a metric label
		return nil, fmt.Errorf("%w: model must be at most %d bytes", ErrInvalid, maxModel)
	}
	var saved json.RawMessage
	var inserted bool
	err := e.pool.QueryRow(ctx, `
		WITH t AS (
			SELECT t.execution_id, s.step_id, t.attempts FROM task t JOIN step_execution s ON s.id = t.step_execution_id
			WHERE t.id = $1 AND t.fencing_token = $2 AND t.status = 'LEASED')
		INSERT INTO step_memo (execution_id, step_id, key, value, attempt, input_tokens, output_tokens, cost_usd, created_at, model)
		SELECT execution_id, step_id, $3, $4, attempts, $5, $6, $7, coalesce($8::timestamptz, now()), $9 FROM t
		ON CONFLICT (execution_id, step_id, key) DO UPDATE SET key = excluded.key -- no change; RETURNING gives the saved row
		RETURNING value, xmax = 0`, taskID, token, key, value, u.InputTokens, u.OutputTokens, u.CostUSD, e.now(), u.Model).Scan(&saved, &inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		e.metrics.stale.WithLabelValues("memo").Inc()
		return nil, ErrStaleToken
	}
	if err == nil && inserted { // xmax = 0: this call inserted the row, so its usage is new
		e.metrics.llmTokens.WithLabelValues(u.Model, "input").Add(float64(u.InputTokens))
		e.metrics.llmTokens.WithLabelValues(u.Model, "output").Add(float64(u.OutputTokens))
		e.metrics.llmCost.WithLabelValues(u.Model).Add(u.CostUSD)
	}
	return saved, err
}
