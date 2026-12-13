package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"chronos/internal/api"
	"chronos/internal/engine"
	"chronos/internal/testdb"
	"chronos/sdk/go/chronos"
)

// killable is a worker's network: once killed, every request fails, like a process that died.
type killable struct{ dead atomic.Bool }

func (k *killable) RoundTrip(r *http.Request) (*http.Response, error) {
	if k.dead.Load() {
		return nil, errors.New("worker killed")
	}
	return http.DefaultTransport.RoundTrip(r)
}

// dieBefore is an LLM that kills its worker when asked for call number n, before the call is made.
type dieBefore struct {
	LLM
	n     int
	seen  atomic.Int32
	kill  func()
	block <-chan struct{}
}

func (d *dieBefore) Complete(ctx context.Context, prompt string) (string, chronos.Usage, error) {
	if int(d.seen.Add(1)) == d.n {
		d.kill()
		<-d.block // a dead process never returns
		return "", chronos.Usage{}, errors.New("dead")
	}
	return d.LLM.Complete(ctx, prompt)
}

// Phase 7 acceptance: an agent killed mid-run resumes on another worker without repeating the LLM
// calls it already finished, a 429 is retried after its Retry-After, and the run's token spend,
// including the dead worker's calls, is recorded.
func TestAgentKilledMidRunResumesWithoutRepeatingCalls(t *testing.T) {
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := engine.New(pool, log)
	e.LeaseTTL, e.SweepInterval, e.PollRecheck = time.Second, 100*time.Millisecond, 100*time.Millisecond
	e.ProviderLimits = map[string]int{"llm": 2}
	ctx, cancel := context.WithCancel(context.Background())
	go e.Run(ctx)
	srv := httptest.NewServer(api.Handler(e, log, ""))
	defer srv.Close()
	fake := newFakeServer(1, 0) // the very first LLM request gets a 429
	llmSrv := httptest.NewServer(fake)
	defer llmSrv.Close()
	block := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(block)
	defer cancel()

	c := &chronos.Client{URL: srv.URL}
	if _, err := c.RegisterWorkflow(ctx, workflow("llm")); err != nil {
		t.Fatal(err)
	}
	id, err := c.Start(ctx, "research", input{Topic: "durable agents", Calls: 5}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Signal(ctx, id, "approval", nil, ""); err != nil { // buffered until approve waits
		t.Fatal(err)
	}

	// Worker A: attempt 1 hits the 429; attempt 2 saves calls 1-3, then dies asking for call 4.
	net := &killable{}
	startB := make(chan struct{})
	llmA := &dieBefore{LLM: fakeLLM{url: llmSrv.URL}, n: 5, block: block, // 5th Complete: the 429, then calls 1-3, then call 4
		kill: func() { net.dead.Store(true); close(startB) }}
	a := &chronos.Worker{Client: &chronos.Client{URL: srv.URL, HTTP: &http.Client{Transport: net}}, ID: "a",
		Queues: []string{queue}, Handlers: handlers(llmA), Heartbeat: 200 * time.Millisecond, Log: log}
	wg.Go(func() { _ = a.Run(ctx) })

	select {
	case <-startB:
	case <-time.After(20 * time.Second):
		t.Fatal("worker a never reached call 4")
	}
	b := &chronos.Worker{Client: c, ID: "b", Queues: []string{queue}, Handlers: handlers(fakeLLM{url: llmSrv.URL}),
		Heartbeat: 200 * time.Millisecond, Log: log}
	wg.Go(func() { _ = b.Run(ctx) })

	var x *chronos.Execution
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if x, err = c.GetExecution(ctx, id); err != nil {
			t.Fatal(err)
		}
		if x.Status != "RUNNING" || time.Now().After(deadline) {
			break
		}
	}
	if x.Status != "COMPLETED" {
		t.Fatalf("status = %s (%s), want COMPLETED", x.Status, x.Error)
	}
	calls, repeats, limited := fake.stats()
	if repeats != 0 || calls != 6 || limited != 1 {
		t.Fatalf("fake llm: %d answers, %d repeated, %d rate-limited; want 6 answers (5 research + recheck), 0 repeated, 1 rate-limited", calls, repeats, limited)
	}
	for _, s := range x.Steps {
		if s.StepID == "research" && s.Attempt != 3 {
			t.Fatalf("research took %d attempts, want 3 (429, killed, resumed)", s.Attempt)
		}
	}
	if x.Usage.Calls != 6 || x.Usage.OutputTokens != 6*12 || x.Usage.CostUSD < 6*0.0003-1e-9 {
		t.Fatalf("usage = %+v, want all 6 saved calls counted", x.Usage)
	}
}
