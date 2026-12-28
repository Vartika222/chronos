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
	Usage     Usage           `json:"usage"`                // what the calls its steps saved cost (SaveMemo)
	Costs     []StepCost      `json:"costs"`                // the same, per step and model
	RetryOf   string          `json:"retry_of,omitempty"`   // the run this one retries
	RetriedBy string          `json:"retried_by,omitempty"` // the run that retries this one
}

// StepCost is what one step's saved calls to one model cost, across all its attempts.
type StepCost struct {
	StepID       string  `json:"step_id"`
	Model        string  `json:"model"`
	Calls        int     `json:"calls"`
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CostUSD      float64 `json:"cost_usd"`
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
	return e.workflow(ctx, e.pool, namespaceOf(ctx), name, version)
}

func (e *Engine) GetExecution(ctx context.Context, id string) (*Execution, error) {
	x := &Execution{ID: id}
	err := e.pool.QueryRow(ctx, `
		SELECT namespace, def_name, def_version, status, input, output, coalesce(error, ''), deadline_at, created_at, updated_at,
		       coalesce(retry_of::text, ''), coalesce((SELECT r.id::text FROM workflow_execution r WHERE r.retry_of = x.id LIMIT 1), '')
		FROM workflow_execution x WHERE id = $1 AND namespace = $2`, id, namespaceOf(ctx)).
		Scan(&x.Namespace, &x.Workflow, &x.Version, &x.Status, &x.Input, &x.Output, &x.Error, &x.Deadline, &x.CreatedAt, &x.UpdatedAt,
			&x.RetryOf, &x.RetriedBy)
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
	if x.Steps, err = fromArchive(ctx, e, id, "steps", x.Steps); err != nil {
		return nil, err
	}
	err = e.pool.QueryRow(ctx, `
		SELECT coalesce(sum(input_tokens), 0), coalesce(sum(output_tokens), 0), coalesce(sum(cost_usd), 0)::float8, count(*)
		FROM step_memo WHERE execution_id = $1`, id).Scan(&x.Usage.InputTokens, &x.Usage.OutputTokens, &x.Usage.CostUSD, &x.Usage.Calls)
	if err != nil {
		return nil, err
	}
	rows, err = e.pool.Query(ctx, `
		SELECT step_id, model, count(*)::int, sum(input_tokens), sum(output_tokens), sum(cost_usd)::float8
		FROM step_memo WHERE execution_id = $1 GROUP BY step_id, model ORDER BY sum(cost_usd) DESC, step_id, model`, id)
	if err != nil {
		return nil, err
	}
	x.Costs, err = pgx.CollectRows(rows, pgx.RowToStructByPos[StepCost])
	return x, err
}

func (e *Engine) History(ctx context.Context, id string) ([]Event, error) {
	if err := e.visibleRun(ctx, id); err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, `SELECT seq, type, data, at FROM history_event WHERE execution_id = $1 ORDER BY seq`, id)
	if err != nil {
		return nil, err
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
	if err != nil {
		return nil, err
	}
	return fromArchive(ctx, e, id, "history", events)
}

func (e *Engine) Workers(ctx context.Context) ([]Worker, error) {
	rows, err := e.pool.Query(ctx, `
		SELECT id, queues, last_heartbeat, status FROM worker WHERE namespace = $1 ORDER BY id`, namespaceOf(ctx))
	if err != nil {
		return nil, err
	}
	ws, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Worker])
	for _, w := range ws {
		for i, q := range w.Queues {
			w.Queues[i] = unscoped(namespaceOf(ctx), q)
		}
	}
	return ws, err
}

// ExecutionSummary is one row of the execution list (no input, output or steps).
type ExecutionSummary struct {
	ID        string    `json:"id"`
	Workflow  string    `json:"workflow"`
	Version   int       `json:"version"`
	Status    string    `json:"status"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	RetryOf   string    `json:"retry_of,omitempty"`
	CostUSD   float64   `json:"cost_usd"` // what its saved calls cost
}

// ListExecutions returns the newest executions first. Empty status or workflow means any. before, if set, is
// the last run of the previous page: the list goes on from there (ErrNotFound if that run is gone).
func (e *Engine) ListExecutions(ctx context.Context, status, workflow, before string, limit int) ([]ExecutionSummary, error) {
	if before != "" {
		if err := e.visibleRun(ctx, before); err != nil {
			return nil, err
		}
	}
	rows, err := e.pool.Query(ctx, `
		SELECT id, def_name, def_version, status, coalesce(error, ''), created_at, updated_at, coalesce(retry_of::text, ''),
		       coalesce((SELECT sum(m.cost_usd) FROM step_memo m WHERE m.execution_id = workflow_execution.id), 0)::float8
		FROM workflow_execution
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR def_name = $2) AND namespace = $4
		  AND ($5 = '' OR (created_at, id) < (SELECT b.created_at, b.id FROM workflow_execution b WHERE b.id = nullif($5, '')::uuid))
		ORDER BY created_at DESC, id DESC LIMIT $3`, status, workflow, limit, namespaceOf(ctx), before)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ExecutionSummary])
}

// Attempt is one try at one step, as recorded when a worker claimed it.
type Attempt struct {
	StepID    string     `json:"step_id"`
	AttemptNo int        `json:"attempt"`
	WorkerID  string     `json:"worker_id"`
	StartedAt time.Time  `json:"started_at"`
	EndedAt   *time.Time `json:"ended_at"`
	Result    string     `json:"result,omitempty"` // empty while running; COMPLETED | FAILED | LEASE_EXPIRED | TIMED_OUT | CANCELLED
	Error     string     `json:"error,omitempty"`
}

// Attempts returns every attempt of every step of an execution, oldest first.
func (e *Engine) Attempts(ctx context.Context, id string) ([]Attempt, error) {
	if err := e.visibleRun(ctx, id); err != nil {
		return nil, err
	}
	rows, err := e.pool.Query(ctx, `
		SELECT s.step_id, a.attempt_no, a.worker_id, a.started_at, a.ended_at, coalesce(a.result, ''), coalesce(a.error, '')
		FROM attempt a JOIN task t ON t.id = a.task_id JOIN step_execution s ON s.id = t.step_execution_id
		WHERE t.execution_id = $1 ORDER BY a.started_at, a.id`, id)
	if err != nil {
		return nil, err
	}
	attempts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Attempt])
	if err != nil {
		return nil, err
	}
	return fromArchive(ctx, e, id, "attempts", attempts)
}

// CountExecutions returns how many executions are in each status, counting only those created at or after since
// (the zero time counts all).
func (e *Engine) CountExecutions(ctx context.Context, since time.Time) (map[string]int, error) {
	rows, err := e.pool.Query(ctx, `SELECT status, count(*) FROM workflow_execution
		WHERE created_at >= $1 AND namespace = $2 GROUP BY status`, since, namespaceOf(ctx))
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	var status string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&status, &n}, func() error { counts[status] = n; return nil })
	return counts, err
}
