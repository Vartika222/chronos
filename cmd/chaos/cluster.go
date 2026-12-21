package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"chronos/sdk/go/chronos"

	"github.com/jackc/pgx/v5/pgxpool"
)

// runCluster drives the phase 11 experiments from a pod: it hosts the fake payment provider, starts
// every run at once and judges the result with the same invariants as the laptop run. Kubernetes
// supplies the rest: KEDA scales the workers, and Chaos Mesh or deploy/kind/run.sh injects the faults.
// Everything here must outlive a database failover, so errors are retried until the timeout.
func runCluster(server, paymentAddr string, cfg config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	defer pool.Close()
	x := &experiment{cfg: cfg, pool: pool, pay: newProvider(), stale: map[string]float64{}}
	paySrv := &http.Server{Addr: paymentAddr, Handler: x.pay, ReadHeaderTimeout: 5 * time.Second}
	payFailed := make(chan error, 1)
	go func() { payFailed <- paySrv.ListenAndServe() }()
	defer func() { _ = paySrv.Close() }()

	c := &chronos.Client{URL: server, APIKey: os.Getenv("CHRONOS_API_KEY"),
		HTTP: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}
	for _, wf := range workflows() {
		if err := retry(ctx, func() error { _, err := c.RegisterWorkflow(ctx, wf); return err }); err != nil {
			return err
		}
	}
	var since time.Time
	if err := retry(ctx, func() error { return pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&since) }); err != nil {
		return err
	}
	began := time.Now()
	started := make(chan struct{})
	go func() {
		defer close(started)
		jobs := make(chan int)
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() {
				for i := range jobs {
					name, input := shape(i)
					_ = retry(ctx, func() error {
						_, err := c.Start(ctx, name, input, fmt.Sprintf("chaos-%d-%d", since.UnixNano(), i))
						return err
					})
				}
			})
		}
		for i := range cfg.n {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
	}()
	fmt.Printf("%d workflows against %s\n", cfg.n, server)

	allStarted := false
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("gave up after %s: %w", time.Since(began).Round(time.Second), ctx.Err())
		case err := <-payFailed:
			return fmt.Errorf("payment provider: %w", err)
		case <-started:
			started, allStarted = nil, true
			fmt.Printf("all %d started after %s\n", cfg.n, time.Since(began).Round(time.Second))
		case <-time.After(5 * time.Second):
		}
		var open, ready, leased, busy int
		qctx, done := context.WithTimeout(ctx, 5*time.Second)
		err := pool.QueryRow(qctx, `SELECT
			(SELECT count(*) FROM workflow_execution WHERE created_at >= $1 AND status IN ('RUNNING', 'COMPENSATING')),
			(SELECT count(*) FROM task WHERE status = 'READY'),
			(SELECT count(*) FROM task WHERE status = 'LEASED'),
			(SELECT count(DISTINCT lease_owner) FROM task WHERE status = 'LEASED')`, since).Scan(&open, &ready, &leased, &busy)
		done()
		at := time.Since(began).Round(time.Second)
		if err != nil {
			fmt.Printf("%s: database unavailable\n", at)
			continue
		}
		fmt.Printf("%s: %d open, %d ready, %d running on %d workers\n", at, open, ready, leased, busy)
		if allStarted && open == 0 {
			return x.finish(ctx, since, true)
		}
	}
}

// retry calls f until it succeeds or ctx ends.
func retry(ctx context.Context, f func() error) error {
	for {
		err := f()
		if err == nil {
			return nil
		}
		sleepCtx(ctx, 250*time.Millisecond)
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
	}
}
