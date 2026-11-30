// loadgen measures Chronos against a running chronos-server, using the 5-step order shape,
// in-process SDK workers with no-op handlers, and timings read back from Postgres.
//
// Two modes, because a saturated queue makes latency meaningless and a paced one hides capacity:
//
//	go run ./cmd/loadgen -workflows 2000           # throughput: preload a backlog, then time the drain
//	go run ./cmd/loadgen -workflows 2000 -rate 100 # latency: workers running, starts paced at 100/s
//
// Needs DATABASE_URL pointing at the server's database.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"chronos/sdk/go/chronos"
	"chronos/spec"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "chronos server")
	workers := flag.Int("workers", 20, "worker count")
	concurrency := flag.Int("concurrency", 4, "tasks in flight per worker")
	workflows := flag.Int("workflows", 2000, "workflows to start (5 tasks each)")
	starters := flag.Int("starters", 16, "concurrent start requests")
	rate := flag.Int("rate", 0, "workflow starts per second with workers running (0 = preload backlog, then drain)")
	flag.Parse()
	if err := run(*url, *workers, *concurrency, *workflows, *starters, *rate); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(url string, workers, concurrency, workflows, starters, rate int) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	defer pool.Close()

	// Default transports keep only 2 idle connections per host, which would churn sockets under load.
	hc := &http.Client{Timeout: 45 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 1024}}
	c := &chronos.Client{URL: url, APIKey: os.Getenv("CHRONOS_API_KEY"), HTTP: hc}
	name := fmt.Sprintf("bench-%d", time.Now().Unix()) // own workflow and queue per run
	q := func(id string, deps ...string) spec.Step { return spec.Step{ID: id, Queue: name, DependsOn: deps} }
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: name, Steps: []spec.Step{
		q("validate"), q("reserve", "validate"), q("charge", "validate"), q("ship", "reserve", "charge"), q("notify", "ship"),
	}}); err != nil {
		return err
	}

	noop := func(context.Context, *chronos.Task) (any, error) { return nil, nil }
	h := map[string]chronos.Handler{"validate": noop, "reserve": noop, "charge": noop, "ship": noop, "notify": noop}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	var workersAt time.Time // database clock, like the updated_at it is compared with
	startWorkers := func() error {
		if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&workersAt); err != nil {
			return err
		}
		for i := range workers {
			w := &chronos.Worker{Client: c, ID: fmt.Sprintf("%s-w%d", name, i), Queues: []string{name}, Handlers: h, Concurrency: concurrency, Log: quiet}
			go func() { _ = w.Run(ctx) }()
		}
		return nil
	}
	if rate > 0 {
		if err := startWorkers(); err != nil {
			return err
		}
	}

	fmt.Printf("%d workflows (%d tasks), %d workers x %d, rate %d/s (0 = backlog)\n", workflows, workflows*5, workers, concurrency, rate)
	begin := time.Now()
	var tick <-chan time.Time
	if rate > 0 {
		t := time.NewTicker(time.Second / time.Duration(rate))
		defer t.Stop()
		tick = t.C
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	var startErr error
	var once sync.Once
	for range starters {
		wg.Go(func() {
			for i := range jobs {
				if _, err := c.Start(ctx, name, map[string]int{"i": i}, ""); err != nil {
					once.Do(func() { startErr = err })
				}
			}
		})
	}
	for i := range workflows {
		if tick != nil {
			<-tick
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if startErr != nil {
		return startErr
	}
	startSecs := time.Since(begin).Seconds()
	if rate == 0 {
		if err := startWorkers(); err != nil {
			return err
		}
	}

	for {
		var left int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflow_execution WHERE def_name = $1 AND status = 'RUNNING'`, name).Scan(&left); err != nil {
			return err
		}
		if left == 0 {
			break
		}
		if time.Since(begin) > 10*time.Minute {
			return fmt.Errorf("%d workflows still running after 10 minutes", left)
		}
		time.Sleep(200 * time.Millisecond)
	}

	var completed, tasks int
	var lastDone time.Time
	var p []float64 // p50, p95, p99
	err = pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'COMPLETED'), max(updated_at) FROM workflow_execution WHERE def_name = $1`,
		name).Scan(&completed, &lastDone)
	if err != nil {
		return err
	}
	secs := lastDone.Sub(workersAt).Seconds()
	// Dispatch latency: task became ready (available_at, set at scheduling statement time; it still
	// includes the rest of that transaction and its commit) -> a worker claimed it (first attempt started).
	err = pool.QueryRow(ctx, `
		SELECT count(*), percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
			ORDER BY extract(epoch FROM a.started_at - t.available_at) * 1000)
		FROM attempt a JOIN task t ON t.id = a.task_id JOIN workflow_execution x ON x.id = t.execution_id
		WHERE x.def_name = $1 AND a.attempt_no = 1`, name).Scan(&tasks, &p)
	if err != nil {
		return err
	}
	if tasks == 0 {
		return fmt.Errorf("no tasks ran")
	}

	fmt.Printf("completed:          %d / %d workflows\n", completed, workflows)
	fmt.Printf("start throughput:   %.0f starts/s (%d concurrent starters)\n", float64(workflows)/startSecs, starters)
	fmt.Printf("tasks:              %d done %.2fs after workers started\n", tasks, secs)
	fmt.Printf("task throughput:    %.0f tasks/s\n", float64(tasks)/secs)
	fmt.Printf("dispatch latency:   p50 %.1fms  p95 %.1fms  p99 %.1fms (ready -> claimed)\n", p[0], p[1], p[2])
	return nil
}
