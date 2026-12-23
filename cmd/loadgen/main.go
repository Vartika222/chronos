// loadgen measures Chronos against a running chronos-server, using the 5-step order shape,
// in-process SDK workers with no-op handlers, and timings read back from Postgres.
//
// Three modes, because a saturated queue makes latency meaningless and a paced one hides capacity:
//
//	go run ./cmd/loadgen -workflows 2000           # throughput: preload a backlog, then time the drain
//	go run ./cmd/loadgen -workflows 2000 -rate 100 # latency: workers running, starts paced at 100/s
//	go run ./cmd/loadgen -sweep 10,20,40,80,160    # breaking point: throughput mode per worker count,
//	                                               # with Postgres CPU and lock waits
//
// Needs DATABASE_URL pointing at the server's database. -pprof http://localhost:6060 (the server's
// PPROF_ADDR) saves a 10s CPU profile from each sweep step's drain.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"chronos/sdk/go/chronos"
	"chronos/spec"

	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	url                                       string
	workers, concurrency, workflows, starters int
	rate                                      int
	pgContainer, pprof                        string
}

type result struct {
	completed, tasks    int
	startPerSec, secs   float64
	tasksPerSec         float64
	p                   []float64 // dispatch latency p50, p95, p99 (ms)
	pgCPU               float64   // mean Postgres container CPU %, during the drain (sweep only)
	lockWaits, activeDB float64   // mean sessions waiting on a lock / active, during the drain (sweep only)
}

func main() {
	var c config
	flag.StringVar(&c.url, "url", "http://localhost:8080", "chronos server")
	flag.IntVar(&c.workers, "workers", 20, "worker count")
	flag.IntVar(&c.concurrency, "concurrency", 4, "tasks in flight per worker")
	flag.IntVar(&c.workflows, "workflows", 2000, "workflows to start (5 tasks each)")
	flag.IntVar(&c.starters, "starters", 16, "concurrent start requests")
	flag.IntVar(&c.rate, "rate", 0, "workflow starts per second with workers running (0 = preload backlog, then drain)")
	sweep := flag.String("sweep", "", "comma-separated worker counts: run throughput mode for each")
	flag.StringVar(&c.pgContainer, "pg-container", "deploy-postgres-1", "sweep: Postgres container to read CPU from (docker stats)")
	flag.StringVar(&c.pprof, "pprof", "", "sweep: the server's pprof address, e.g. http://localhost:6060")
	flag.Parse()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fail(fmt.Errorf("DATABASE_URL: %w", err))
	}
	defer pool.Close()

	if *sweep == "" {
		r, err := measure(ctx, pool, c, false)
		if err != nil {
			fail(err)
		}
		fmt.Printf("completed:          %d / %d workflows\n", r.completed, c.workflows)
		fmt.Printf("start throughput:   %.0f starts/s (%d concurrent starters)\n", r.startPerSec, c.starters)
		fmt.Printf("tasks:              %d done %.2fs after workers started\n", r.tasks, r.secs)
		fmt.Printf("task throughput:    %.0f tasks/s\n", r.tasksPerSec)
		fmt.Printf("dispatch latency:   p50 %.1fms  p95 %.1fms  p99 %.1fms (ready -> claimed)\n", r.p[0], r.p[1], r.p[2])
		return
	}
	c.rate = 0
	fmt.Printf("sweep: %d workflows (%d tasks) per step, concurrency %d per worker\n\n", c.workflows, c.workflows*5, c.concurrency)
	fmt.Println("| workers | slots | tasks/s | Postgres CPU | sessions waiting on locks / active |")
	fmt.Println("|---:|---:|---:|---:|---:|")
	best, bestAt := 0.0, 0
	for _, s := range strings.Split(*sweep, ",") {
		w, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			fail(fmt.Errorf("-sweep: %w", err))
		}
		c.workers = w
		r, err := measure(ctx, pool, c, true)
		if err != nil {
			fail(err)
		}
		fmt.Printf("| %d | %d | %.0f | %.0f%% | %.1f / %.1f |\n", w, w*c.concurrency, r.tasksPerSec, r.pgCPU, r.lockWaits, r.activeDB)
		if r.tasksPerSec > best {
			best, bestAt = r.tasksPerSec, w
		}
	}
	fmt.Printf("\nbest: %.0f tasks/s at %d workers\n", best, bestAt)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func measure(ctx context.Context, pool *pgxpool.Pool, cfg config, sample bool) (result, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var r result

	// Default transports keep only 2 idle connections per host, which would churn sockets under load.
	hc := &http.Client{Timeout: 45 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 1024}}
	c := &chronos.Client{URL: cfg.url, APIKey: os.Getenv("CHRONOS_API_KEY"), HTTP: hc}
	name := fmt.Sprintf("bench-%d", time.Now().UnixNano()) // own workflow and queue per run
	q := func(id string, deps ...string) spec.Step { return spec.Step{ID: id, Queue: name, DependsOn: deps} }
	if _, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: name, Steps: []spec.Step{
		q("validate"), q("reserve", "validate"), q("charge", "validate"), q("ship", "reserve", "charge"), q("notify", "ship"),
	}}); err != nil {
		return r, err
	}

	noop := func(context.Context, *chronos.Task) (any, error) { return nil, nil }
	h := map[string]chronos.Handler{"validate": noop, "reserve": noop, "charge": noop, "ship": noop, "notify": noop}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	var workersAt time.Time // database clock, like the updated_at it is compared with
	startWorkers := func() error {
		if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&workersAt); err != nil {
			return err
		}
		for i := range cfg.workers {
			w := &chronos.Worker{Client: c, ID: fmt.Sprintf("%s-w%d", name, i), Queues: []string{name}, Handlers: h, Concurrency: cfg.concurrency, Log: quiet}
			go func() { _ = w.Run(ctx) }()
		}
		return nil
	}
	if cfg.rate > 0 {
		if err := startWorkers(); err != nil {
			return r, err
		}
	}

	if !sample {
		fmt.Printf("%d workflows (%d tasks), %d workers x %d, rate %d/s (0 = backlog)\n", cfg.workflows, cfg.workflows*5, cfg.workers, cfg.concurrency, cfg.rate)
	}
	begin := time.Now()
	var tick <-chan time.Time
	if cfg.rate > 0 {
		t := time.NewTicker(time.Second / time.Duration(cfg.rate))
		defer t.Stop()
		tick = t.C
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	var startErr error
	var once sync.Once
	for range cfg.starters {
		wg.Go(func() {
			for i := range jobs {
				if _, err := c.Start(ctx, name, map[string]int{"i": i}, ""); err != nil {
					once.Do(func() { startErr = err })
				}
			}
		})
	}
	for i := range cfg.workflows {
		if tick != nil {
			<-tick
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if startErr != nil {
		return r, startErr
	}
	r.startPerSec = float64(cfg.workflows) / time.Since(begin).Seconds()
	if cfg.rate == 0 {
		if err := startWorkers(); err != nil {
			return r, err
		}
	}

	var samples sync.WaitGroup
	sampleCtx, stopSampling := context.WithCancel(ctx)
	if sample {
		samples.Go(func() { r.pgCPU = dockerCPU(sampleCtx, cfg.pgContainer) })
		samples.Go(func() { r.lockWaits, r.activeDB = lockWaits(sampleCtx, pool) })
		if cfg.pprof != "" {
			samples.Go(func() { profile(sampleCtx, cfg.pprof, fmt.Sprintf("cpu-%dworkers.pb.gz", cfg.workers)) })
		}
	}
	for {
		var left int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflow_execution WHERE def_name = $1 AND status = 'RUNNING'`, name).Scan(&left); err != nil {
			stopSampling()
			return r, err
		}
		if left == 0 {
			break
		}
		if time.Since(begin) > 10*time.Minute {
			stopSampling()
			return r, fmt.Errorf("%d workflows still running after 10 minutes", left)
		}
		time.Sleep(200 * time.Millisecond)
	}
	stopSampling()
	samples.Wait()

	var lastDone time.Time
	err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'COMPLETED'), max(updated_at) FROM workflow_execution WHERE def_name = $1`,
		name).Scan(&r.completed, &lastDone)
	if err != nil {
		return r, err
	}
	r.tasks = r.completed * 5 // not counted from task: a server with a short CHRONOS_ARCHIVE_AFTER has moved some already
	r.secs = lastDone.Sub(workersAt).Seconds()
	// Dispatch latency: task became ready (available_at, set at scheduling statement time; it still
	// includes the rest of that transaction and its commit) -> a worker claimed it (first attempt started).
	err = pool.QueryRow(ctx, `
		SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
			ORDER BY extract(epoch FROM a.started_at - t.available_at) * 1000)
		FROM attempt a JOIN task t ON t.id = a.task_id JOIN workflow_execution x ON x.id = t.execution_id
		WHERE x.def_name = $1 AND a.attempt_no = 1`, name).Scan(&r.p)
	if err != nil {
		return r, err
	}
	if r.tasks == 0 {
		return r, fmt.Errorf("no tasks ran")
	}
	if r.p == nil {
		r.p = make([]float64, 3) // every run was archived before we could look
	}
	r.tasksPerSec = float64(r.tasks) / r.secs
	return r, nil
}

// dockerCPU averages `docker stats` CPU readings of container until ctx ends; 0 if docker isn't there.
func dockerCPU(ctx context.Context, container string) float64 {
	var sum float64
	var n int
	for ctx.Err() == nil {
		out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", container).Output()
		if err != nil {
			break
		}
		if v, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(string(out)), "%"), 64); err == nil {
			sum += v
			n++
		}
	}
	if n == 0 {
		return 0
	}
	return sum / float64(n)
}

// lockWaits samples pg_stat_activity every 250ms: mean sessions waiting on a lock, and mean active.
func lockWaits(ctx context.Context, pool *pgxpool.Pool) (waiting, active float64) {
	var n int
	for ctx.Err() == nil {
		var w, a int
		if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE wait_event_type = 'Lock'), count(*) FILTER (WHERE state = 'active')
			FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()`).Scan(&w, &a); err == nil {
			waiting += float64(w)
			active += float64(a)
			n++
		}
		time.Sleep(250 * time.Millisecond)
	}
	if n == 0 {
		return 0, 0
	}
	return waiting / float64(n), active / float64(n)
}

// profile saves a 10s CPU profile from the server's pprof listener (shorter if the drain ends first).
func profile(ctx context.Context, base, file string) {
	req, err := http.NewRequestWithContext(ctx, "GET", base+"/debug/pprof/profile?seconds=10", nil)
	if err != nil {
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	f, err := os.Create(file)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	_, _ = io.Copy(f, resp.Body)
}
