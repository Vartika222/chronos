// Order example: a 5-step workflow with a parallel branch.
//
//	go run ./examples/order -start 20     # register the workflow and start 20 executions
//	go run ./examples/order -worker w1    # run a worker until killed (start several, kill some)
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"chronos/sdk/go/chronos"
	"chronos/spec"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "chronos server")
	start := flag.Int("start", 0, "register the workflow and start this many executions")
	worker := flag.String("worker", "", "run a worker with this id")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := &chronos.Client{URL: *url, APIKey: os.Getenv("CHRONOS_API_KEY")}

	switch {
	case *start > 0:
		q := func(id string, deps ...string) spec.Step { return spec.Step{ID: id, Queue: "orders", DependsOn: deps} }
		v, err := c.RegisterWorkflow(ctx, spec.Workflow{Name: "order", Steps: []spec.Step{
			q("validate"), q("reserve", "validate"), q("charge", "validate"), q("ship", "reserve", "charge"), q("notify", "ship"),
		}})
		check(err)
		run := time.Now().UnixNano()
		for i := range *start {
			id, err := c.Start(ctx, "order", map[string]int{"order": i}, fmt.Sprintf("order-%d-%d", run, i))
			check(err)
			fmt.Println(id)
		}
		fmt.Fprintf(os.Stderr, "started %d executions of order v%d\n", *start, v)

	case *worker != "":
		// Each step "works" for 0.5-2s so there is time to kill a worker mid-step.
		work := func(ctx context.Context, t *chronos.Task) (any, error) {
			select {
			case <-time.After(time.Duration(500+rand.IntN(1500)) * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return map[string]string{"step": t.StepID, "worker": *worker, "idempotency_key": t.IdempotencyKey}, nil
		}
		h := map[string]chronos.Handler{}
		for _, s := range []string{"validate", "reserve", "charge", "ship", "notify"} {
			h[s] = work
		}
		w := &chronos.Worker{Client: c, ID: *worker, Queues: []string{"orders"}, Handlers: h, Concurrency: 4,
			Log: slog.New(slog.NewTextHandler(os.Stderr, nil)).With("worker", *worker)}
		check(w.Run(ctx))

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
