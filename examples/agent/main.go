// Research agent example: an LLM agent run as a Chronos workflow. The research step loops over LLM
// calls, saving each with chronos.Remember, so a worker killed mid-run resumes without paying for
// the calls it already made. Then a human approves (or the approval expires after 24h), the
// findings are re-checked, and only then is the report published.
//
//	go run ./examples/agent -fake-llm :18282 -fake-429 3     # a fake LLM that counts every answer
//	go run ./examples/agent -worker w1 -llm http://localhost:18282
//	go run ./examples/agent -worker w1 -llm claude          # real Claude Opus 5.5 (needs ANTHROPIC_API_KEY or `ant auth login`)
//	go run ./examples/agent -start 10 -approve              # start 10 runs and approve them up front
//	go run ./examples/agent -fake-llm :18282 -fake-stale     # every recheck says STALE: runs fail at recheck (UI demo)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"chronos/sdk/go/chronos"
	"chronos/spec"

	"github.com/anthropics/anthropic-sdk-go/v2"
)

const queue = "agents"

// workflow is the research agent's definition; provider names the LLM for per-provider limits.
func workflow(provider string) spec.Workflow {
	agentStep := func(id string, deps ...string) spec.Step {
		return spec.Step{ID: id, Queue: queue, Provider: provider, DependsOn: deps,
			Retry: &spec.RetryPolicy{MaxAttempts: 6, InitialIntervalMS: 1000, BackoffCoefficient: 2, MaxIntervalMS: 30_000}}
	}
	return spec.Workflow{Name: "research", Steps: []spec.Step{
		agentStep("research"),
		{ID: "approve", Type: spec.SignalWait, Signal: "approval", TimeoutMS: (24 * time.Hour).Milliseconds(), DependsOn: []string{"research"}},
		agentStep("recheck", "approve"), // facts can go stale while a human decides: check again before the irreversible step
		{ID: "publish", Queue: queue, DependsOn: []string{"recheck"}},
	}}
}

const recheckPrompt = "Do these findings still hold? Answer STALE if not.\n"

// input is what each run researches.
type input struct {
	Topic string `json:"topic"`
	Calls int    `json:"calls"` // LLM calls the research step makes
}

func handlers(llm LLM) map[string]chronos.Handler {
	return map[string]chronos.Handler{
		"research": func(ctx context.Context, t *chronos.Task) (any, error) {
			var in input
			if err := json.Unmarshal(t.Input, &in); err != nil {
				return nil, chronos.NonRetryable(err)
			}
			var notes []string
			for i := 1; i <= in.Calls; i++ {
				prompt := fmt.Sprintf("Research %q, step %d of %d. Notes so far:\n%s", in.Topic, i, in.Calls, strings.Join(notes, "\n"))
				note, err := call(ctx, t, fmt.Sprintf("llm-%d", i), llm, prompt)
				if err != nil {
					return nil, err
				}
				notes = append(notes, note)
			}
			return map[string]any{"topic": in.Topic, "notes": notes}, nil
		},
		"recheck": func(ctx context.Context, t *chronos.Task) (any, error) {
			var found struct {
				Notes []string `json:"notes"`
			}
			if err := t.Result(ctx, "research", &found); err != nil {
				return nil, chronos.NonRetryable(err)
			}
			verdict, err := call(ctx, t, "recheck", llm, recheckPrompt+strings.Join(found.Notes, "\n"))
			if err != nil {
				return nil, err
			}
			if strings.Contains(verdict, "STALE") {
				return nil, chronos.NonRetryable(errors.New("findings no longer hold: " + verdict))
			}
			return map[string]string{"verdict": verdict}, nil
		},
		"publish": func(ctx context.Context, t *chronos.Task) (any, error) {
			// The irreversible step: a real one would post the report, keyed by t.IdempotencyKey.
			return map[string]string{"published_as": t.IdempotencyKey}, nil
		},
	}
}

// call makes one LLM call at most once per step (chronos.Remember); a 429 retries the step after
// the provider's Retry-After instead of its backoff.
func call(ctx context.Context, t *chronos.Task, key string, llm LLM, prompt string) (string, error) {
	text, err := chronos.Remember(ctx, t, key, func(ctx context.Context) (string, chronos.Usage, error) {
		return llm.Complete(ctx, prompt)
	})
	if rl := (rateLimited{}); errors.As(err, &rl) {
		return "", chronos.RetryAfter(err, rl.after)
	}
	return text, err
}

func main() {
	url := flag.String("url", "http://localhost:8080", "chronos server")
	fakeAddr := flag.String("fake-llm", "", "serve a fake LLM on this address")
	fake429 := flag.Int("fake-429", 0, "fake LLM: answer the first N requests with 429 Retry-After: 1")
	fakeLatency := flag.Duration("fake-latency", 300*time.Millisecond, "fake LLM: time per answer")
	fakeStale := flag.Bool("fake-stale", false, "fake LLM: answer every recheck STALE, so runs fail at recheck")
	worker := flag.String("worker", "", "run a worker with this id")
	llmFlag := flag.String("llm", "", `worker: the fake LLM's URL, or "claude"`)
	start := flag.Int("start", 0, "register the workflow and start this many runs")
	calls := flag.Int("calls", 5, "start: LLM calls per research step")
	provider := flag.String("provider", "llm", "start: the provider name the LLM steps carry (for CHRONOS_PROVIDER_LIMITS)")
	approve := flag.Bool("approve", false, "start: approve each run up front (the signal waits until the step does)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	c := &chronos.Client{URL: *url, APIKey: os.Getenv("CHRONOS_API_KEY")}

	switch {
	case *fakeAddr != "":
		log.Info("fake llm listening", "addr", *fakeAddr)
		f := newFakeServer(*fake429, *fakeLatency)
		f.stale = *fakeStale
		srv := &http.Server{Addr: *fakeAddr, Handler: f, ReadHeaderTimeout: 10 * time.Second}
		go func() { <-ctx.Done(); _ = srv.Close() }() // ctx owns SIGTERM and Ctrl-C, so stop on it
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			check(err)
		}

	case *worker != "":
		var llm LLM = fakeLLM{url: *llmFlag}
		if *llmFlag == "claude" {
			llm = claudeLLM{c: anthropic.NewClient()}
		} else if *llmFlag == "" {
			check(errors.New(`-worker needs -llm (a fake LLM URL or "claude")`))
		}
		w := &chronos.Worker{Client: c, ID: *worker, Queues: []string{queue}, Handlers: handlers(llm), Concurrency: 4,
			Log: log.With("worker", *worker)}
		check(w.Run(ctx))

	case *start > 0:
		v, err := c.RegisterWorkflow(ctx, workflow(*provider))
		check(err)
		run := time.Now().UnixNano()
		for i := range *start {
			topic := fmt.Sprintf("topic-%d-%d", run, i)
			id, err := c.Start(ctx, "research", input{Topic: topic, Calls: *calls}, topic)
			check(err)
			if *approve {
				check(c.Signal(ctx, id, "approval", map[string]bool{"approved": true}, "approve-"+id))
			}
			fmt.Println(id)
		}
		fmt.Fprintf(os.Stderr, "started %d runs of research v%d\n", *start, v)

	default:
		flag.Usage()
		os.Exit(2)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
