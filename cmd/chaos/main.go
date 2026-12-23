// chaos runs the phase 10 experiment: N workflows of three shapes (refund with a durable timer,
// an order saga that fails 5% of the time, a 10-way fan-out) on two chronos-servers and many worker
// processes, while it kills workers and servers, pauses workers past their lease (zombies), and
// uses Toxiproxy (embedded, on 127.0.0.1) for latency, connection resets and partitions. Then it checks chaos/invariants.sql
// and prints throughput, queue wait, lease expiries, duplicates absorbed and recovery times.
//
//	DATABASE_URL=postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable go run ./cmd/chaos -workflows 100000
//	... go run ./cmd/chaos -workflows 100000 -faults=false   # baseline: same run, no faults
//
// Run it from the repository root: it builds chronos-server and re-runs itself as the workers.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"chronos/sdk/go/chronos"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	role := flag.String("role", "", "\"cluster\" drives a run against -server from inside Kubernetes (deploy/kind); internal: \"worker\" runs one worker process")
	id := flag.String("id", "", "worker: id")
	server := flag.String("server", "", "worker: chronos server URL")
	paymentURL := flag.String("payment", "", "worker: fake payment provider URL")
	concurrency := flag.Int("concurrency", 8, "tasks in flight per worker")
	n := flag.Int("workflows", 2000, "workflows to start")
	workers := flag.Int("workers", 20, "worker processes, split across the two servers")
	faults := flag.Bool("faults", true, "inject faults (false = baseline)")
	timeout := flag.Duration("timeout", 30*time.Minute, "give up if runs are still going after this")
	report := flag.String("report", "", "also write the report as JSON to this file")
	direct := flag.Bool("direct", false, "workers talk to the servers directly, without Toxiproxy (no network faults)")
	scale := flag.Float64("fault-interval", 1, "multiply the time between faults by this (0.25 for a short run that still hits every fault)")
	flag.Parse()

	var err error
	switch *role {
	case "worker":
		if *id == "" {
			*id, _ = os.Hostname() // in Kubernetes, the pod's name
		}
		err = runWorker(*id, *server, *paymentURL, *concurrency)
	case "cluster":
		err = runCluster(*server, ":8383", config{n: *n, timeout: *timeout, report: *report})
	default:
		err = run(config{n: *n, workers: *workers, concurrency: *concurrency, faults: *faults,
			timeout: *timeout, report: *report, scale: *scale, direct: *direct})
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(1)
	}
}

type config struct {
	n, workers, concurrency int
	faults, direct          bool
	timeout                 time.Duration
	report                  string
	scale                   float64
}

const (
	toxiAddr    = "127.0.0.1:18474" // Toxiproxy's API, run inside this process
	paymentAddr = "127.0.0.1:18383"
	serverPort  = 18181 // servers listen on 18181 and 18182; Toxiproxy fronts them on 28181 and 28182
	proxyPort   = 28181
)

// experiment is one run's shared state: processes, the fault log and the fake payment provider.
type experiment struct {
	cfg     config
	pool    *pgxpool.Pool
	dir     string
	self    string
	servers []*proc
	workers []*proc
	pay     *provider
	tox     *toxi

	mu     sync.Mutex
	events []event
	stale  map[string]float64 // last chronos_stale_reports_total per server incarnation
}

type event struct {
	At     time.Time `json:"at"` // database clock, like the attempt rows it is compared with
	Kind   string    `json:"kind"`
	Target string    `json:"target"`
}

func run(cfg config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if _, err := os.Stat("go.mod"); err != nil {
		return fmt.Errorf("run from the repository root")
	}
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	defer pool.Close()
	dir, err := os.MkdirTemp("", "chronos-chaos-")
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	x := &experiment{cfg: cfg, pool: pool, dir: dir, self: self, pay: newProvider(),
		tox: &toxi{url: "http://" + toxiAddr}, stale: map[string]float64{}}
	defer x.stopAll()
	fmt.Println("logs:", dir)

	bin := filepath.Join(dir, "chronos-server")
	if out, err := exec.Command("go", "build", "-o", bin, "./cmd/chronos-server").CombinedOutput(); err != nil {
		return fmt.Errorf("build chronos-server: %v\n%s", err, out)
	}
	front := proxyPort // where workers and starts reach the servers
	if cfg.direct {
		front = serverPort
	} else if err := x.tox.setup(); err != nil {
		return fmt.Errorf("toxiproxy: %w", err)
	}
	paySrv := &http.Server{Addr: paymentAddr, Handler: x.pay, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = paySrv.ListenAndServe() }()
	defer func() { _ = paySrv.Close() }()

	for i := range 2 {
		p := &proc{name: fmt.Sprintf("s%d", i+1), bin: bin, log: filepath.Join(dir, fmt.Sprintf("s%d.log", i+1)),
			env: []string{fmt.Sprintf("ADDR=:%d", serverPort+i), "CHRONOS_ARCHIVE_AFTER=0"}} // invariants.sql reads the busy tables
		x.servers = append(x.servers, p)
		if err := x.startServer(ctx, i); err != nil {
			return err
		}
	}
	direct := &chronos.Client{URL: fmt.Sprintf("http://localhost:%d", serverPort)}
	for _, wf := range workflows() {
		if _, err := direct.RegisterWorkflow(ctx, wf); err != nil {
			return err
		}
	}
	var since time.Time
	if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&since); err != nil {
		return err
	}
	for k := range cfg.workers {
		g := k % 2 // pinned to one server, through its proxy
		p := &proc{name: fmt.Sprintf("s%d-w%d", g+1, k), bin: self, log: filepath.Join(dir, fmt.Sprintf("s%d-w%d.log", g+1, k)),
			args: []string{"-role", "worker", "-id", fmt.Sprintf("s%d-w%d", g+1, k), "-server", fmt.Sprintf("http://127.0.0.1:%d", front+g),
				"-payment", "http://" + paymentAddr, "-concurrency", fmt.Sprint(cfg.concurrency)}}
		x.workers = append(x.workers, p)
		if err := p.start(); err != nil {
			return err
		}
	}

	runCtx, endRun := context.WithCancel(ctx)
	defer endRun()
	go x.scrapeStale(runCtx)
	if cfg.faults {
		go x.killWorkers(runCtx)
		go x.pauseWorkers(runCtx)
		go x.killServers(runCtx)
		if !cfg.direct {
			go x.networkEpisodes(runCtx)
			go x.partitions(runCtx)
		}
	}
	fmt.Printf("%d workflows, %d workers x %d, faults %v\n", cfg.n, cfg.workers, cfg.concurrency, cfg.faults)
	began := time.Now()
	started := make(chan error, 1)
	go func() { started <- x.startRuns(runCtx, since, front) }()

	allStarted := false
	for {
		select {
		case err := <-started:
			if err != nil {
				return err
			}
			allStarted = true
			fmt.Printf("all %d started after %s\n", cfg.n, time.Since(began).Round(time.Second))
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
		var open int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflow_execution WHERE created_at >= $1
			AND def_name LIKE 'chaos-%' AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'COMPENSATION_FAILED')`,
			since).Scan(&open); err != nil {
			return err
		}
		if allStarted && open == 0 {
			break
		}
		if time.Since(began) > cfg.timeout {
			fmt.Printf("timeout: %d runs still open\n", open)
			break
		}
		fmt.Printf("%s: %d open\n", time.Since(began).Round(time.Second), open)
	}
	endRun()
	x.stopAll() // also resumes paused workers before killing them
	if err := x.tox.reset(); !cfg.direct && err != nil {
		fmt.Println("toxiproxy reset:", err)
	}
	return x.finish(ctx, since, allStarted)
}

// startRuns starts every run with an idempotency key, retrying through the other server on errors,
// so a server killed mid-request can't lose or duplicate a start.
func (x *experiment) startRuns(ctx context.Context, since time.Time, front int) error {
	clients := []*chronos.Client{
		{URL: fmt.Sprintf("http://127.0.0.1:%d", front), HTTP: &http.Client{Timeout: 10 * time.Second}},
		{URL: fmt.Sprintf("http://127.0.0.1:%d", front+1), HTTP: &http.Client{Timeout: 10 * time.Second}},
	}
	run := since.UnixNano()
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for i := range jobs {
				name, input := shape(i)
				for try := 0; ctx.Err() == nil; try++ {
					if _, err := clients[(i+try)%2].Start(ctx, name, input, fmt.Sprintf("chaos-%d-%d", run, i)); err == nil {
						break
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
		})
	}
	for i := range x.cfg.n {
		select {
		case jobs <- i:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	return ctx.Err()
}

func (x *experiment) record(kind, target string) {
	var at time.Time
	if err := x.pool.QueryRow(context.Background(), `SELECT clock_timestamp()`).Scan(&at); err != nil {
		at = time.Now()
	}
	x.mu.Lock()
	x.events = append(x.events, event{at, kind, target})
	x.mu.Unlock()
	fmt.Printf("  fault: %s %s\n", kind, target)
}

// every runs f at jittered intervals in [lo, hi] after an initial delay, all times scale, until ctx ends.
func (x *experiment) every(ctx context.Context, first, lo, hi time.Duration, f func()) {
	s := func(d time.Duration) time.Duration { return time.Duration(float64(d) * x.cfg.scale) }
	first, lo, hi = s(first), s(lo), s(hi)
	wait := first
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		f()
		wait = lo + rand.N(hi-lo+1)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// killWorkers SIGKILLs a random running worker every 5-15s and restarts it 2s later.
func (x *experiment) killWorkers(ctx context.Context) {
	x.every(ctx, 5*time.Second, 5*time.Second, 15*time.Second, func() {
		p := pick(x.workers)
		if p == nil || !p.kill() {
			return
		}
		x.record("worker_kill", p.name)
		go func() {
			sleepCtx(ctx, 2*time.Second)
			if ctx.Err() == nil {
				_ = p.start()
			}
		}()
	})
}

// pauseWorkers SIGSTOPs a random worker for 40s, longer than the 30s lease: its tasks are reclaimed
// and rerun elsewhere, and when it resumes it is a zombie whose late reports must be refused.
func (x *experiment) pauseWorkers(ctx context.Context) {
	x.every(ctx, 30*time.Second, 60*time.Second, 60*time.Second, func() {
		p := pick(x.workers)
		if p == nil || !p.pause() {
			return
		}
		x.record("worker_pause", p.name)
		go func() {
			sleepCtx(ctx, 40*time.Second)
			p.resume()
			x.record("worker_resume", p.name)
		}()
	})
}

// killServers SIGKILLs one server every 2 minutes and restarts it at once.
func (x *experiment) killServers(ctx context.Context) {
	x.every(ctx, 2*time.Minute, 2*time.Minute, 2*time.Minute, func() {
		i := rand.IntN(len(x.servers))
		x.record("server_kill", x.servers[i].name)
		x.servers[i].kill()
		if err := x.startServer(ctx, i); err != nil {
			fmt.Println("restart", x.servers[i].name, err)
			return
		}
		x.record("server_up", x.servers[i].name)
	})
}

// networkEpisodes adds 200ms latency and resets 1% of worker connections for 30s every 90s.
func (x *experiment) networkEpisodes(ctx context.Context) {
	x.every(ctx, 60*time.Second, 90*time.Second, 90*time.Second, func() {
		if err := x.tox.degrade(true); err != nil {
			fmt.Println("toxiproxy:", err)
			return
		}
		x.record("network_degraded", "all")
		sleepCtx(ctx, 30*time.Second)
		_ = x.tox.degrade(false)
		x.record("network_ok", "all")
	})
}

// partitions cuts one server off from its workers for 45s every 5 minutes.
func (x *experiment) partitions(ctx context.Context) {
	x.every(ctx, 150*time.Second, 5*time.Minute, 5*time.Minute, func() {
		name := fmt.Sprintf("server%d", 1+rand.IntN(2))
		if err := x.tox.enable(name, false); err != nil {
			fmt.Println("toxiproxy:", err)
			return
		}
		x.record("partition", name)
		sleepCtx(ctx, 45*time.Second)
		_ = x.tox.enable(name, true)
		x.record("partition_healed", name)
	})
}

func (x *experiment) startServer(ctx context.Context, i int) error {
	p := x.servers[i]
	if err := p.start(); err != nil {
		return err
	}
	url := fmt.Sprintf("http://localhost:%d/healthz", serverPort+i)
	for range 100 {
		if resp, err := http.Get(url); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		sleepCtx(ctx, 100*time.Millisecond)
	}
	return fmt.Errorf("%s did not become healthy; see %s", p.name, p.log)
}

// scrapeStale reads each server's stale-report counter every 2s. Counters reset when a server is
// killed, so the last value of every incarnation is kept and summed; a kill can lose up to 2s.
func (x *experiment) scrapeStale(ctx context.Context) {
	hc := &http.Client{Timeout: time.Second}
	for ctx.Err() == nil {
		for i, p := range x.servers {
			resp, err := hc.Get(fmt.Sprintf("http://localhost:%d/metrics", serverPort+i))
			if err != nil {
				continue
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			var sum float64
			for line := range strings.Lines(string(body)) {
				if strings.HasPrefix(line, "chronos_stale_reports_total{") {
					var v float64
					if _, err := fmt.Sscan(line[strings.LastIndexByte(line, ' ')+1:], &v); err == nil {
						sum += v
					}
				}
			}
			x.mu.Lock()
			x.stale[fmt.Sprintf("%s#%d", p.name, p.incarnation())] = sum
			x.mu.Unlock()
		}
		sleepCtx(ctx, 2*time.Second)
	}
}

func (x *experiment) stopAll() {
	for _, p := range append(append([]*proc{}, x.workers...), x.servers...) {
		p.resume()
		p.kill()
	}
}

// writeJSON writes v to path, indented.
func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
