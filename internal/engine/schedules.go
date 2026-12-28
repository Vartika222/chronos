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
	"github.com/robfig/cron/v3"
)

// Schedules (ADR 0011). Every server looks for due schedules. Each due time is an Idempotent request, so it
// starts one run however many servers see it, or crash between starting the run and moving the schedule on.

// Schedule starts a run of a workflow's latest version at each time its cron expression names.
type Schedule struct {
	Name      string          `json:"name"`
	Workflow  string          `json:"workflow"`
	Cron      string          `json:"cron"` // "minute hour day month weekday" or @hourly, @daily...; UTC, or a zone with "CRON_TZ=Asia/Kolkata 0 9 * * *"
	Input     json.RawMessage `json:"input"`
	TimeoutMS int64           `json:"timeout_ms"` // each run's deadline; 0 = none
	NextAt    time.Time       `json:"next_at"`
	LastRunID string          `json:"last_run_id,omitempty"`
}

// parseCron returns a schedule whose times are in UTC unless the expression names a zone.
func parseCron(expr string) (cron.Schedule, error) {
	if strings.Contains(expr, "@every") { // counts from whenever it last ran, so it would drift
		return nil, errors.New("@every isn't supported; use e.g. */5 * * * *")
	}
	if strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=") {
		if !strings.Contains(expr, " ") { // the parser panics on this
			return nil, errors.New("a time zone without a schedule")
		}
	} else {
		expr = "CRON_TZ=UTC " + expr
	}
	return cron.ParseStandard(expr)
}

// PutSchedule creates the schedule s.Name, or replaces it. Its first run is at the next time cron names, except
// that with the same cron it keeps its place, so putting it again at every startup loses no run that is due.
// NextAt and LastRunID are ignored. ErrNotFound if there is no such workflow.
func (e *Engine) PutSchedule(ctx context.Context, s Schedule) (*Schedule, error) {
	if !spec.ValidID(s.Name) {
		return nil, fmt.Errorf("%w: invalid schedule name %q", ErrInvalid, s.Name)
	}
	if s.TimeoutMS < 0 {
		return nil, fmt.Errorf("%w: timeout_ms must not be negative", ErrInvalid)
	}
	times, err := parseCron(s.Cron)
	if err != nil {
		return nil, fmt.Errorf("%w: cron %q: %v", ErrInvalid, s.Cron, err)
	}
	var input any
	if len(s.Input) > 0 {
		input = s.Input
	}
	ns := namespaceOf(ctx)
	var now time.Time
	var known bool
	if err := e.pool.QueryRow(ctx, `SELECT coalesce($1::timestamptz, now()), EXISTS (SELECT 1 FROM workflow_definition WHERE namespace = $2 AND name = $3)`,
		e.now(), ns, s.Workflow).Scan(&now, &known); err != nil {
		return nil, err
	}
	if !known {
		return nil, fmt.Errorf("workflow %s: %w", s.Workflow, ErrNotFound)
	}
	if s.NextAt = times.Next(now); s.NextAt.IsZero() {
		return nil, fmt.Errorf("%w: cron %q never comes", ErrInvalid, s.Cron)
	}
	err = e.pool.QueryRow(ctx, `
		INSERT INTO schedule (namespace, name, workflow, cron, input, timeout_ms, next_at) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (namespace, name) DO UPDATE SET workflow = $3, cron = $4, input = $5, timeout_ms = $6,
			next_at = CASE WHEN schedule.cron = $4 THEN schedule.next_at ELSE $7 END
		RETURNING next_at, last_run_id`, ns, s.Name, s.Workflow, s.Cron, input, s.TimeoutMS, s.NextAt).Scan(&s.NextAt, &s.LastRunID)
	return &s, err
}

// Schedules lists the caller's schedules by name.
func (e *Engine) Schedules(ctx context.Context) ([]Schedule, error) {
	rows, err := e.pool.Query(ctx, `SELECT name, workflow, cron, input, timeout_ms, next_at, last_run_id
		FROM schedule WHERE namespace = $1 ORDER BY name`, namespaceOf(ctx))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Schedule])
}

// DeleteSchedule stops a schedule. Runs it started go on.
func (e *Engine) DeleteSchedule(ctx context.Context, name string) error {
	tag, err := e.pool.Exec(ctx, `DELETE FROM schedule WHERE namespace = $1 AND name = $2`, namespaceOf(ctx), name)
	if err == nil && tag.RowsAffected() == 0 {
		return fmt.Errorf("schedule %s: %w", name, ErrNotFound)
	}
	return err
}

// StartScheduledOnce starts a run for every schedule that is due and returns how many schedules it moved on. A
// schedule that missed several times (no server was up) runs once and goes on from now. One that can't start,
// because of an error or its tenant's quota, stays due and is tried again at the next pass; the others still run.
// shortcut: one at a time, on every server; start them in parallel if thousands share a minute.
func (e *Engine) StartScheduledOnce(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, e.PassTimeout)
	defer cancel()
	rows, err := e.pool.Query(ctx, `SELECT namespace, name, workflow, cron, input, timeout_ms, next_at, coalesce($1::timestamptz, now())
		FROM schedule WHERE next_at <= coalesce($1::timestamptz, now()) ORDER BY next_at`, e.now())
	if err != nil {
		return 0, err
	}
	type due struct {
		ns  string
		s   Schedule
		now time.Time
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (d due, err error) {
		return d, r.Scan(&d.ns, &d.s.Name, &d.s.Workflow, &d.s.Cron, &d.s.Input, &d.s.TimeoutMS, &d.s.NextAt, &d.now)
	})
	if err != nil {
		return 0, err
	}
	n := 0
	var failed error
	for _, d := range list {
		moved, err := e.startScheduled(WithNamespace(ctx, d.ns), d.s, d.now)
		if errors.Is(err, ErrQuota) {
			continue // not a fault to log at every pass; its next_at stays in the past until a slot is free
		} else if err != nil {
			failed = errors.Join(failed, fmt.Errorf("schedule %s/%s: %w", d.ns, d.s.Name, err))
		} else if moved {
			n++
		}
	}
	return n, failed
}

// startScheduled starts the run s owes for s.NextAt, then moves s on, unless another server or an edit already has.
func (e *Engine) startScheduled(ctx context.Context, s Schedule, now time.Time) (moved bool, err error) {
	times, err := parseCron(s.Cron)
	if err != nil {
		return false, err
	}
	run, err := e.StartExecution(ctx, StartRequest{Workflow: s.Workflow, Input: s.Input,
		Timeout: time.Duration(s.TimeoutMS) * time.Millisecond, schedule: &s})
	if err != nil {
		return false, err
	}
	tag, err := e.pool.Exec(ctx, `UPDATE schedule SET next_at = $4, last_run_id = $5 WHERE namespace = $1 AND name = $2 AND next_at = $3`,
		namespaceOf(ctx), s.Name, s.NextAt, times.Next(now), run)
	return err == nil && tag.RowsAffected() == 1, err
}
