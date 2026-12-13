package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"chronos/spec"

	"github.com/jackc/pgx/v5"
)

type Execution struct {
	ID        string          `json:"id"`
	Namespace string          `json:"namespace"`
	Workflow  string          `json:"workflow"`
	Version   int             `json:"version"`
	Status    Status          `json:"status"`
	Input     json.RawMessage `json:"input"`
	Output    json.RawMessage `json:"output"`
	Error     string          `json:"error,omitempty"`
	Deadline  *time.Time      `json:"deadline_at,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
	Steps     []StepState     `json:"steps"`
	Usage     Usage           `json:"usage"` // what the calls its steps saved cost (SaveMemo)
}

type StepState struct {
	StepID  string          `json:"step_id"`
	Status  string          `json:"status"`
	Attempt int             `json:"attempt"`
	Output  json.RawMessage `json:"output"`
	Error   string          `json:"error,omitempty"`
}

type Event struct {
	Seq  int             `json:"seq"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
	At   time.Time       `json:"at"`
}

type Worker struct {
	ID            string    `json:"id"`
	Queues        []string  `json:"queues"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Status        string    `json:"status"`
}

func (e *Engine) GetWorkflow(ctx context.Context, name string, version int) (*spec.Workflow, error) {
	return e.workflow(ctx, e.pool, name, version)
}

func (e *Engine) GetExecution(ctx context.Context, id string) (*Execution, error) {
	x := &Execution{ID: id}
	err := e.pool.QueryRow(ctx, `
		SELECT namespace, def_name, def_version, status, input, output, coalesce(error, ''), deadline_at, created_at, updated_at
		FROM workflow_execution WHERE id = $1`, id).
		Scan(&x.Namespace, &x.Workflow, &x.Version, &x.Status, &x.Input, &x.Output, &x.Error, &x.Deadline, &x.CreatedAt, &x.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, `
		SELECT step_id, status, attempt, output, coalesce(error, '') AS error
		FROM step_execution WHERE execution_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	if x.Steps, err = pgx.CollectRows(rows, pgx.RowToStructByPos[StepState]); err != nil {
		return nil, err
	}
	err = e.pool.QueryRow(ctx, `
		SELECT coalesce(sum(input_tokens), 0), coalesce(sum(output_tokens), 0), coalesce(sum(cost_usd), 0)::float8, count(*)
		FROM step_memo WHERE execution_id = $1`, id).Scan(&x.Usage.InputTokens, &x.Usage.OutputTokens, &x.Usage.CostUSD, &x.Usage.Calls)
	return x, err
}

func (e *Engine) History(ctx context.Context, id string) ([]Event, error) {
	rows, err := e.pool.Query(ctx, `SELECT seq, type, data, at FROM history_event WHERE execution_id = $1 ORDER BY seq`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
}

func (e *Engine) Workers(ctx context.Context) ([]Worker, error) {
	rows, err := e.pool.Query(ctx, `SELECT id, queues, last_heartbeat, status FROM worker ORDER BY id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Worker])
}
