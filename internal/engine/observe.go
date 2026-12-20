package engine

import (
	"context"
	"encoding/hex"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"net/http"
)

// metrics are the Prometheus series one engine exports. Each engine has its own registry, so
// several engines in one process (tests) don't collide.
type metrics struct {
	reg       *prometheus.Registry
	started   *prometheus.CounterVec
	finished  *prometheus.CounterVec
	attempts  *prometheus.CounterVec
	claimWait prometheus.Histogram
	llmTokens *prometheus.CounterVec
	llmCost   *prometheus.CounterVec
	stale     *prometheus.CounterVec
}

func newMetrics(e *Engine) *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		started: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_executions_started_total",
			Help: "Executions started."}, []string{"workflow"}),
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_executions_finished_total",
			Help: "Executions that reached a final status."}, []string{"workflow", "status"}),
		// shortcut: attempts ended by a cancel or a failed run's revocation (cancelSteps) are not counted; count them there if needed.
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_attempts_total",
			Help: "Attempts that ended, by result (COMPLETED, FAILED, LEASE_EXPIRED, TIMED_OUT)."}, []string{"result"}),
		claimWait: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "chronos_task_claim_wait_seconds",
			Help:    "Time from a task becoming claimable to a worker claiming it.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}}),
		llmTokens: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_llm_tokens_total",
			Help: "Tokens of saved LLM calls, by model and kind (input, output)."}, []string{"model", "kind"}),
		llmCost: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_llm_cost_usd_total",
			Help: "Cost of saved LLM calls in US dollars, by model."}, []string{"model"}),
		stale: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chronos_stale_reports_total",
			Help: "Calls refused because the caller's lease was lost (a zombie worker), by call (report, heartbeat, memo)."}, []string{"call"}),
	}
	m.reg.MustRegister(m.started, m.finished, m.attempts, m.claimWait, m.llmTokens, m.llmCost, m.stale,
		queueDepth{e, prometheus.NewDesc("chronos_queue_ready_tasks", "Tasks claimable now, per queue.", []string{"queue"}, nil)},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for _, r := range []string{"COMPLETED", "FAILED", "LEASE_EXPIRED", "TIMED_OUT"} {
		m.attempts.WithLabelValues(r) // export zeros, so SLO ratios have a value before the first failure
	}
	for _, c := range []string{"report", "heartbeat", "memo"} {
		m.stale.WithLabelValues(c)
	}
	return m
}

// MetricsHandler serves this engine's Prometheus metrics.
func (e *Engine) MetricsHandler() http.Handler {
	return promhttp.HandlerFor(e.metrics.reg, promhttp.HandlerOpts{})
}

// queueDepth reads READY task counts from Postgres on each scrape, so every server reports the same numbers.
type queueDepth struct {
	e    *Engine
	desc *prometheus.Desc
}

func (q queueDepth) Describe(ch chan<- *prometheus.Desc) { ch <- q.desc }

func (q queueDepth) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := q.e.pool.Query(ctx, `
		SELECT queue, count(*) FROM task WHERE status = 'READY' AND available_at <= coalesce($1::timestamptz, now()) GROUP BY queue`, q.e.now())
	if err != nil {
		ch <- prometheus.NewInvalidMetric(q.desc, err)
		return
	}
	var queue string
	var n int64
	if _, err := pgx.ForEachRow(rows, []any{&queue, &n}, func() error {
		ch <- prometheus.MustNewConstMetric(q.desc, prometheus.GaugeValue, float64(n), queue)
		return nil
	}); err != nil {
		ch <- prometheus.NewInvalidMetric(q.desc, err)
	}
}

// endedAttempt is an attempt a transition ended, observed after commit.
type endedAttempt struct {
	taskID  int64
	stepID  string
	attempt int
	result  string
}

// observe records a committed transition: a final status, ended attempts, and their trace spans.
func (e *Engine) observe(ctx context.Context, x *execution, before Status) {
	if x.status != before && x.status != StatusRunning && x.status != StatusCompensating {
		e.metrics.finished.WithLabelValues(x.wf.Name, string(x.status)).Inc()
	}
	for _, a := range x.ended {
		e.metrics.attempts.WithLabelValues(a.result).Inc()
		if e.Tracer != nil {
			e.traceAttempt(context.WithoutCancel(ctx), x, a)
		}
	}
}

// executionTrace is the trace every span of one execution belongs to: its trace id is the
// execution id, so pasting an execution id into a trace viewer finds it. The parent span is
// never exported; viewers show the attempts as the trace's top-level spans.
func executionTrace(ctx context.Context, execID string) context.Context {
	var tid trace.TraceID
	if b, err := hex.DecodeString(strings.ReplaceAll(execID, "-", "")); err == nil && len(b) == len(tid) {
		copy(tid[:], b)
	}
	var sid trace.SpanID
	copy(sid[:], tid[8:])
	return trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled, Remote: true}))
}

// traceAttempt exports one span for the attempt, from its start to its end, with a child span per
// LLM call it saved (SaveMemo). Failures to read are logged, never returned: tracing is best effort.
func (e *Engine) traceAttempt(ctx context.Context, x *execution, a endedAttempt) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var worker, msg string
	var started, ended time.Time
	if err := e.pool.QueryRow(ctx, `
		SELECT worker_id, started_at, ended_at, coalesce(error, '') FROM attempt WHERE task_id = $1 AND attempt_no = $2`,
		a.taskID, a.attempt).Scan(&worker, &started, &ended, &msg); err != nil {
		e.log.Debug("trace attempt", "err", err)
		return
	}
	_, span := e.Tracer.Start(executionTrace(ctx, x.id), "attempt "+a.stepID, trace.WithTimestamp(started),
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("chronos.execution_id", x.id), attribute.String("chronos.workflow", x.wf.Name),
			attribute.String("chronos.step_id", a.stepID), attribute.Int("chronos.attempt", a.attempt),
			attribute.String("chronos.worker_id", worker), attribute.String("chronos.result", a.result)))
	if a.result != "COMPLETED" {
		span.SetStatus(codes.Error, msg)
	}
	spanCtx := trace.ContextWithSpan(ctx, span)

	rows, err := e.pool.Query(ctx, `
		SELECT key, model, input_tokens, output_tokens, cost_usd::float8, created_at FROM step_memo
		WHERE execution_id = $1 AND step_id = $2 AND attempt = $3 ORDER BY created_at, key`, x.id, a.stepID, a.attempt)
	if err == nil {
		// shortcut: a call's start isn't recorded, so its span runs from the previous save (or the
		// attempt's start) to its own save; record started_at in SaveMemo if exact call latency matters.
		from := started
		var key, model string
		var in, out int64
		var cost float64
		var at time.Time
		_, err = pgx.ForEachRow(rows, []any{&key, &model, &in, &out, &cost, &at}, func() error {
			_, c := e.Tracer.Start(spanCtx, "llm "+model, trace.WithTimestamp(from), trace.WithSpanKind(trace.SpanKindClient),
				trace.WithAttributes(attribute.String("gen_ai.request.model", model),
					attribute.Int64("gen_ai.usage.input_tokens", in), attribute.Int64("gen_ai.usage.output_tokens", out),
					attribute.Float64("chronos.cost_usd", cost), attribute.String("chronos.memo_key", key)))
			c.End(trace.WithTimestamp(at))
			from = at
			return nil
		})
	}
	if err != nil {
		e.log.Debug("trace llm calls", "err", err)
	}
	span.End(trace.WithTimestamp(ended))
}
