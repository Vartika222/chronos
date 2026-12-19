# Phase 9 proof: observability and UI

**Gate:** an operator finds a failed step, its error and its LLM cost from the UI in under a minute.

Recorded on 2026-12-19 against a local server, with the research agent and a fake LLM whose rechecks answer STALE (`-fake-stale`), so each run spends on LLM calls and then fails at its `recheck` step.

1. **Executions → Failed.** Each failed run's row shows its error and what its LLM calls cost.
2. **Open the run** ([failed-run.jpg](failed-run.jpg)). The error names the step (`recheck`) and the reason, the graph shows `recheck` failed and `publish` cancelled, and the header shows the run's LLM cost.
3. **Scroll to Cost** ([cost-and-attempts.jpg](cost-and-attempts.jpg)). The attempt table shows the failed attempt with its worker and error; the cost table splits the spend by step and model.
4. **Retry as new run** opens the new run, marked "retry of" the old one.

That is two clicks and one scroll. [operator.test.tsx](../../ui/src/operator.test.tsx) replays the same path in CI.

[grafana.jpg](grafana.jpg) is the dashboard during the same session: both SLOs, failed runs, LLM spend, claim latency percentiles, runs and attempts by result, and LLM cost per model. In Jaeger, the failed run's trace (looked up by its execution id) held the `research` and `recheck` attempt spans and an `llm fake-llm` span per saved call.

To rerun it, see "Observability" in the [README](../../README.md).
