package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"chronos/sdk/go/chronos"
	"chronos/spec"
)

const queue = "chaos"

// workflows are the experiment's three shapes. Every activity retries generously: a lease lost to
// a kill counts as an attempt, and the run must only fail where the experiment says it should.
func workflows() []spec.Workflow {
	retry := &spec.RetryPolicy{MaxAttempts: 30, InitialIntervalMS: 100, BackoffCoefficient: 2, MaxIntervalMS: 2000}
	act := func(id string, deps ...string) spec.Step {
		return spec.Step{ID: id, Queue: queue, DependsOn: deps, Retry: retry}
	}
	charge := act("charge", "reserve")
	charge.Compensate = "refund"
	reserve := act("reserve")
	reserve.Compensate = "release"
	fan := spec.Workflow{Name: "chaos-fanout", Steps: []spec.Step{act("split")}}
	var parts []string
	for i := range 10 {
		p := act(fmt.Sprintf("part%d", i), "split")
		p.Activity = "part"
		fan.Steps = append(fan.Steps, p)
		parts = append(parts, p.ID)
	}
	fan.Steps = append(fan.Steps, act("join", parts...))
	return []spec.Workflow{
		{Name: "chaos-refund", Steps: []spec.Step{
			act("validate"),
			{ID: "hold", Type: spec.Timer, DurationMS: 1000, DependsOn: []string{"validate"}}, // a durable timer per run
			act("payout", "hold"), act("notify", "payout"),
		}},
		{Name: "chaos-order", Steps: []spec.Step{reserve, charge, act("book", "charge"), act("notify", "book")}},
		fan,
	}
}

// shape picks run i's workflow and input: 40% refund, 40% order (5% of them fail at book), 20% fan-out.
func shape(i int) (name string, input map[string]any) {
	input = map[string]any{"i": i, "amount": 1000 + i%5000}
	switch i % 5 {
	case 0, 1:
		return "chaos-refund", input
	case 2, 3:
		input["fail_book"] = (i/5)%20 == 0
		return "chaos-order", input
	default:
		return "chaos-fanout", input
	}
}

// runWorker is one worker process: SDK worker, handlers that do 5-50ms of work, and payment calls
// keyed by the task's idempotency key.
func runWorker(id, server, paymentURL string, concurrency int) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := &chronos.Client{URL: server, APIKey: os.Getenv("CHRONOS_API_KEY"), HTTP: &http.Client{Timeout: 45 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 256}}}
	pay := &http.Client{Timeout: 5 * time.Second}

	work := func(ctx context.Context) error {
		select {
		case <-time.After(time.Duration(5+rand.IntN(46)) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := func(ctx context.Context, path string, body map[string]any) error {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, "POST", paymentURL+path, bytes.NewReader(b))
		if err != nil {
			return err
		}
		resp, err := pay.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		switch {
		case resp.StatusCode == http.StatusConflict: // charge refused: its key was refunded first
			return chronos.NonRetryable(errors.New("payment: charge voided"))
		case resp.StatusCode != http.StatusOK:
			return fmt.Errorf("payment %s: %s", path, resp.Status) // includes the injected lost acks: retried
		}
		return nil
	}
	noop := func(ctx context.Context, _ *chronos.Task) (any, error) { return nil, work(ctx) }
	pay1 := func(ctx context.Context, t *chronos.Task) (any, error) {
		var in struct {
			Amount int `json:"amount"`
		}
		if err := json.Unmarshal(t.Input, &in); err != nil {
			return nil, chronos.NonRetryable(err)
		}
		if err := work(ctx); err != nil {
			return nil, err
		}
		return nil, call(ctx, "/charges", map[string]any{"key": t.IdempotencyKey, "amount": in.Amount,
			"execution_id": t.ExecutionID, "step": t.StepID})
	}
	h := map[string]chronos.Handler{
		"validate": noop, "notify": noop, "reserve": noop, "release": noop, "split": noop, "part": noop, "join": noop,
		"payout": pay1, "charge": pay1,
		"refund": func(ctx context.Context, t *chronos.Task) (any, error) {
			if err := work(ctx); err != nil {
				return nil, err
			}
			return nil, call(ctx, "/refunds", map[string]any{"key": t.IdempotencyKey, "execution_id": t.ExecutionID, "step": t.Compensates})
		},
		"book": func(ctx context.Context, t *chronos.Task) (any, error) {
			var in struct {
				FailBook bool `json:"fail_book"`
			}
			if err := json.Unmarshal(t.Input, &in); err != nil {
				return nil, chronos.NonRetryable(err)
			}
			if err := work(ctx); err != nil {
				return nil, err
			}
			if in.FailBook {
				return nil, chronos.NonRetryable(errors.New("no seats left"))
			}
			return nil, nil
		},
	}
	w := &chronos.Worker{Client: c, ID: id, Queues: []string{queue}, Handlers: h, Concurrency: concurrency,
		Log: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})).With("worker", id)}
	return w.Run(ctx)
}
