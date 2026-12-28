// Package chronos is the Go client and worker SDK for a Chronos server.
package chronos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"chronos/spec"
)

// Client talks to the Chronos REST API.
type Client struct {
	URL    string // e.g. http://localhost:8080
	APIKey string
	HTTP   *http.Client // defaults to a client with a 45s timeout (long-polls wait up to 30s)
}

// HTTPError is a non-2xx response from the server.
type HTTPError struct {
	Status int
	Body   string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("chronos: HTTP %d: %s", e.Status, e.Body) }

var defaultHTTP = &http.Client{Timeout: 45 * time.Second}

func (c *Client) do(ctx context.Context, method, path string, headers map[string]string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	hc := c.HTTP
	if hc == nil {
		hc = defaultHTTP
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		// Read to EOF before closing, or the transport drops the connection instead of reusing it:
		// one new TCP connection per call ran a busy worker out of ephemeral ports.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, &HTTPError{Status: resp.StatusCode, Body: string(bytes.TrimSpace(b))}
	}
	if out != nil && resp.StatusCode != http.StatusNoContent {
		return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode, nil
}

// RegisterWorkflow registers a definition and returns its version.
func (c *Client) RegisterWorkflow(ctx context.Context, wf spec.Workflow) (int, error) {
	var out struct {
		Version int `json:"version"`
	}
	_, err := c.do(ctx, "POST", "/v1/workflows", nil, wf, &out)
	return out.Version, err
}

// Start begins an execution of the latest version of a workflow. A non-empty idempotencyKey
// makes retries of the same call return the same execution.
func (c *Client) Start(ctx context.Context, workflow string, input any, idempotencyKey string) (string, error) {
	return c.StartWith(ctx, workflow, input, StartOptions{IdempotencyKey: idempotencyKey})
}

// StartOptions are the optional settings for StartWith.
type StartOptions struct {
	IdempotencyKey string        // repeating a start with the same key returns the same execution
	Timeout        time.Duration // > 0: the execution ends as TIMED_OUT if still running after this
}

// StartWith starts an execution of the latest version of workflow.
func (c *Client) StartWith(ctx context.Context, workflow string, input any, o StartOptions) (string, error) {
	var out struct {
		ID string `json:"id"`
	}
	body := map[string]any{"input": input}
	if o.Timeout > 0 {
		body["timeout_ms"] = o.Timeout.Milliseconds()
	}
	_, err := c.do(ctx, "POST", "/v1/workflows/"+url.PathEscape(workflow)+"/executions", idemHeader(o.IdempotencyKey), body, &out)
	return out.ID, err
}

// Signal delivers a named signal to an execution: the first signal-wait step waiting for name
// completes with payload as its output, or the signal is buffered until one waits. With an
// idempotency key, a retried call is delivered once.
func (c *Client) Signal(ctx context.Context, executionID, name string, payload any, idempotencyKey string) error {
	_, err := c.do(ctx, "POST", "/v1/executions/"+url.PathEscape(executionID)+"/signals", idemHeader(idempotencyKey),
		map[string]any{"name": name, "payload": payload}, nil)
	return err
}

// Schedule says what a schedule starts, and when.
type Schedule struct {
	Workflow string        // its latest version runs
	Cron     string        // "0 9 * * *" or "@daily", in UTC; "CRON_TZ=Asia/Kolkata 0 9 * * *" in another zone
	Input    any           // every run's input
	Timeout  time.Duration // > 0: each run ends as TIMED_OUT if still running after this
}

// PutSchedule creates the named schedule, or replaces it, and returns when it next starts a run. Putting the
// same schedule again, e.g. at every startup, changes nothing.
func (c *Client) PutSchedule(ctx context.Context, name string, s Schedule) (time.Time, error) {
	var out struct {
		NextAt time.Time `json:"next_at"`
	}
	_, err := c.do(ctx, "PUT", "/v1/schedules/"+url.PathEscape(name), nil,
		map[string]any{"workflow": s.Workflow, "cron": s.Cron, "input": s.Input, "timeout_ms": s.Timeout.Milliseconds()}, &out)
	return out.NextAt, err
}

// DeleteSchedule stops a schedule. Runs it already started go on.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	_, err := c.do(ctx, "DELETE", "/v1/schedules/"+url.PathEscape(name), nil, nil, nil)
	return err
}

func idemHeader(key string) map[string]string {
	if key == "" {
		return nil
	}
	return map[string]string{"Idempotency-Key": key}
}

// Execution is the server's view of one run.
type Execution struct {
	ID        string                     `json:"id"`
	Workflow  string                     `json:"workflow"`
	Version   int                        `json:"version"`
	Status    string                     `json:"status"`
	Input     json.RawMessage            `json:"input"`
	Output    map[string]json.RawMessage `json:"output"`
	Error     string                     `json:"error,omitempty"`
	CreatedAt time.Time                  `json:"created_at"`
	UpdatedAt time.Time                  `json:"updated_at"`
	Usage     struct {
		Usage
		Calls int `json:"calls"`
	} `json:"usage"` // what the calls saved with Remember cost, over the whole run
	Steps []struct {
		StepID  string          `json:"step_id"`
		Status  string          `json:"status"`
		Attempt int             `json:"attempt"`
		Output  json.RawMessage `json:"output,omitempty"`
		Error   string          `json:"error,omitempty"`
	} `json:"steps"`
}

// Event is one entry in an execution's history, in order.
type Event struct {
	Seq  int             `json:"seq"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
	At   time.Time       `json:"at"`
}

// History returns everything that happened to an execution, in order.
func (c *Client) History(ctx context.Context, id string) ([]Event, error) {
	var h []Event
	_, err := c.do(ctx, "GET", "/v1/executions/"+url.PathEscape(id)+"/history", nil, nil, &h)
	return h, err
}

// Blob returns a large step output stored by the server, by the id in its {"$blob": id} reference.
func (c *Client) Blob(ctx context.Context, id string) (json.RawMessage, error) {
	var b json.RawMessage
	_, err := c.do(ctx, "GET", "/v1/blobs/"+url.PathEscape(id), nil, nil, &b)
	return b, err
}

// Resolve returns raw, or, if raw is a {"$blob": id} reference to a large output, the output itself.
func (c *Client) Resolve(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	var ref struct {
		Blob string `json:"$blob"`
	}
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &ref) != nil || ref.Blob == "" {
		return raw, nil
	}
	return c.Blob(ctx, ref.Blob)
}

func (c *Client) GetExecution(ctx context.Context, id string) (*Execution, error) {
	x := &Execution{}
	_, err := c.do(ctx, "GET", "/v1/executions/"+url.PathEscape(id), nil, nil, x)
	return x, err
}

// Task is one attempt at one step, handed to a Handler.
type Task struct {
	ID             int64                      `json:"id"`
	FencingToken   int64                      `json:"fencing_token"`
	ExecutionID    string                     `json:"execution_id"`
	StepID         string                     `json:"step_id"`
	Activity       string                     `json:"activity"`
	Attempt        int                        `json:"attempt"`
	IdempotencyKey string                     `json:"idempotency_key"`       // pass to external calls; same on every retry of this step
	Compensates    string                     `json:"compensates,omitempty"` // on a compensation: the step to undo (IdempotencyKey is that step's key)
	Input          json.RawMessage            `json:"input"`
	Results        map[string]json.RawMessage `json:"results"`
	Memo           map[string]json.RawMessage `json:"memo,omitempty"` // calls saved by earlier attempts of this step; use Remember
	LeaseExpiresAt time.Time                  `json:"lease_expires_at"`

	client *Client
	mu     sync.Mutex // guards Memo
}

// Result decodes the output of completed step into out, fetching it if it was stored as a blob.
func (t *Task) Result(ctx context.Context, step string, out any) error {
	raw, ok := t.Results[step]
	if !ok {
		return fmt.Errorf("chronos: step %q has no result", step)
	}
	raw, err := t.client.Resolve(ctx, raw)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// Usage is what one call cost. Remember saves it with the call's result; the execution's usage
// adds them up, including calls made by attempts that died before reporting.
type Usage struct {
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CostUSD      float64 `json:"cost_usd"`
	Model        string  `json:"model,omitempty"` // shown in the cost view and on LLM trace spans
}

// Remember returns the result this step saved under key on an earlier attempt, or else runs call,
// saves its result and usage, and returns it. Wrap each expensive call that should never be paid
// for twice, such as an LLM request, so a step retried after a crash replays the calls it already
// made. Keys must come out the same on every attempt, e.g. "llm-1", "llm-2" in call order. If the
// save fails (an error wrapping a 409 means the lease was lost), the result is not returned.
func Remember[T any](ctx context.Context, t *Task, key string, call func(context.Context) (T, Usage, error)) (T, error) {
	var out T
	t.mu.Lock()
	raw, ok := t.Memo[key]
	t.mu.Unlock()
	if ok {
		return out, json.Unmarshal(raw, &out)
	}
	v, u, err := call(ctx)
	if err != nil {
		return out, err
	}
	var resp struct {
		Value json.RawMessage `json:"value"`
	}
	if _, err := t.client.do(ctx, "POST", "/v1/tasks/"+strconv.FormatInt(t.ID, 10)+"/memo", nil,
		map[string]any{"fencing_token": t.FencingToken, "key": key, "value": v, "usage": u}, &resp); err != nil {
		return out, fmt.Errorf("chronos: save %q: %w", key, err)
	}
	t.mu.Lock()
	if t.Memo == nil {
		t.Memo = map[string]json.RawMessage{}
	}
	t.Memo[key] = resp.Value
	t.mu.Unlock()
	return out, json.Unmarshal(resp.Value, &out) // the saved value: another attempt's, if it saved first
}

// Handler runs one activity. Its return value becomes the step's output (JSON-encoded).
type Handler func(ctx context.Context, t *Task) (any, error)

type nonRetryable struct{ error }

func (e nonRetryable) Unwrap() error { return e.error }

// NonRetryable marks an error so the step fails at once instead of being retried.
func NonRetryable(err error) error { return nonRetryable{err} }

type retryAfter struct {
	error
	d time.Duration
}

func (e retryAfter) Unwrap() error { return e.error }

// RetryAfter marks an error so the step is retried after d instead of its backoff, e.g. when a
// provider answers 429 with Retry-After. The attempt still counts toward max_attempts.
func RetryAfter(err error, d time.Duration) error { return retryAfter{err, d} }

// Worker polls queues and runs handlers keyed by activity name.
type Worker struct {
	Client      *Client
	ID          string
	Queues      []string
	Handlers    map[string]Handler
	Concurrency int           // parallel tasks; default 1
	Heartbeat   time.Duration // default 10s; must be well under the server's lease TTL
	Drain       time.Duration // how long a task in flight may keep running after Run's ctx is cancelled; default 20s
	Log         *slog.Logger
}

// Run polls until ctx is cancelled, then shuts down gracefully: it stops polling, lets tasks in
// flight finish and report, and returns. A handler still running after Drain has its context
// cancelled. Give the process at least Drain + 10s (the report) before killing it.
func (w *Worker) Run(ctx context.Context) error {
	if w.ID == "" || len(w.Queues) == 0 {
		return errors.New("chronos: worker needs an ID and queues")
	}
	if w.Log == nil {
		w.Log = slog.Default()
	}
	drain := w.Drain
	if drain <= 0 {
		drain = 20 * time.Second
	}
	// Cutting a poll off the moment ctx ends could drop a task the server just leased to it, which
	// would then wait out its lease; a second is plenty for a claim already under way.
	pollCtx, cancelPoll := outlive(ctx, time.Second)
	defer cancelPoll()
	workCtx, cancelWork := outlive(ctx, drain)
	defer cancelWork()
	n := max(w.Concurrency, 1)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() { w.loop(ctx, pollCtx, workCtx) })
	}
	wg.Wait()
	return nil
}

// outlive returns a context that is cancelled d after ctx is.
func outlive(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(d, cancel) })
	return out, func() { stop(); cancel() }
}

func (w *Worker) loop(ctx, pollCtx, workCtx context.Context) {
	for ctx.Err() == nil {
		t := &Task{}
		status, err := w.Client.do(pollCtx, "POST", "/v1/tasks/poll", nil,
			map[string]any{"worker_id": w.ID, "queues": w.Queues}, t)
		if err != nil {
			if ctx.Err() == nil {
				w.Log.Warn("poll failed", "err", err)
				sleep(ctx, time.Second)
			}
			continue
		}
		if status == http.StatusNoContent {
			continue
		}
		w.run(workCtx, t)
	}
}

func (w *Worker) run(ctx context.Context, t *Task) {
	t.client = w.Client
	log := w.Log.With("task", t.ID, "execution", t.ExecutionID, "step", t.StepID, "attempt", t.Attempt)
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go w.heartbeat(hctx, cancel, t, log)

	var out any
	var err error
	if h := w.Handlers[t.Activity]; h == nil {
		err = NonRetryable(fmt.Errorf("no handler for activity %q", t.Activity))
	} else {
		if out, err = safeCall(hctx, h, t); err == nil {
			out, err = encodeOutput(out)
		}
	}

	if hctx.Err() != nil && ctx.Err() == nil {
		log.Warn("lease lost; abandoning result")
		return
	}
	report := map[string]any{"fencing_token": t.FencingToken}
	if err != nil {
		report["error"] = err.Error()
		report["non_retryable"] = errors.As(err, new(nonRetryable))
		if ra := (retryAfter{}); errors.As(err, &ra) {
			report["retry_after_ms"] = ra.d.Milliseconds()
		}
	} else {
		report["output"] = out
	}
	// Report even if ctx was cancelled: the work is done. Retry transient failures; a lost
	// report is safe (the lease expires and the step reruns with the same idempotency key).
	rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer rcancel()
	for try := 1; ; try++ {
		status, rerr := w.Client.do(rctx, "POST", "/v1/tasks/"+strconv.FormatInt(t.ID, 10)+"/complete", nil, report, nil)
		if status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge {
			if _, ok := report["output"]; ok { // running the step again would only produce it again
				report = map[string]any{"fencing_token": t.FencingToken, "error": unsendable(rerr).Error(), "non_retryable": true}
				continue
			}
		}
		if rerr == nil || (status >= 400 && status < 500) || try == 3 || rctx.Err() != nil {
			if rerr != nil {
				log.Warn("report failed", "err", rerr)
			}
			return
		}
		sleep(rctx, time.Duration(try)*500*time.Millisecond)
	}
}

func (w *Worker) heartbeat(ctx context.Context, lost context.CancelFunc, t *Task, log *slog.Logger) {
	every := w.Heartbeat
	if every <= 0 {
		every = 10 * time.Second
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			status, err := w.Client.do(ctx, "POST", "/v1/tasks/"+strconv.FormatInt(t.ID, 10)+"/heartbeat", nil,
				map[string]int64{"fencing_token": t.FencingToken}, nil)
			if status == http.StatusConflict {
				lost() // a newer attempt owns this task now; stop working on it
				return
			}
			if err != nil && ctx.Err() == nil {
				log.Warn("heartbeat failed", "err", err)
			}
		}
	}
}

// maxOutput is the most the server accepts in a report (32 MiB), less room for the fields around the output.
const maxOutput = 32<<20 - 1024

// encodeOutput fails for good on an output the server can't take: the handler has done its work, and
// running it again would repeat its side effects and end the same way.
func encodeOutput(out any) (any, error) {
	b, err := json.Marshal(out)
	if err == nil && len(b) > maxOutput {
		err = fmt.Errorf("%d bytes, the limit is 32 MiB", len(b))
	}
	if err != nil {
		return nil, NonRetryable(unsendable(err))
	}
	return json.RawMessage(b), nil
}

func unsendable(err error) error { return fmt.Errorf("output can't be sent: %w", err) }

func safeCall(ctx context.Context, h Handler, t *Task) (out any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return h(ctx, t)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
