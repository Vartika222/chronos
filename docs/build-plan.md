# Chronos — 12-Phase Build Plan

Nov 29, 2026 · @powerpuff girls

## Why this plan

Build Chronos as a durable execution engine for AI agents, not only for payments and refunds. That is the reliability problem teams are hitting right now, and it reaches both backend/infra and AI-engineer roles.

- **The problem is current.** Thoughtworks' April 2026 Technology Radar lists ignoring durability in agent workflows as an anti-pattern: LLM and tool calls fail mid-run, stalling agents and raising costs ([Radar](https://www.thoughtworks.com/en-ca/radar/techniques/ignoring-durability-in-agent-workflows)). Martin Fowler's site published a long-horizon-agents piece on 10 November 2026 built around the same patterns Chronos implements: durable steps, durable waits, idempotency keys, sagas ([article](https://martinfowler.com/articles/durable-execution-agents.html)).
- **Agents add failure modes plain workflows don't have.** LLM calls hit timeouts, quota exhaustion and rate limits, and large LLM payloads bloat workflow history ([Render](https://render.com/articles/durable-workflow-platforms-ai-agents-llm-workloads.md)). Agents also wait on humans for days, act on facts that go stale meanwhile, and report failure for actions that actually succeeded ([Fowler](https://martinfowler.com/articles/durable-execution-agents.html)).
- **What that adds to Chronos:** an LLM step type with rate-limit-aware retries and token accounting; large payloads offloaded to object storage; approvals that expire and get re-checked before irreversible steps; workflow versioning so in-flight runs finish on the rules they started with; a Python SDK and an MCP server so agents can drive it.

The core stays the same as in the main design doc: Go, Postgres as the queue, leases with fencing tokens, idempotency keys, and a chaos test with real numbers. The 12 phases run about a week each at a part-time pace. Start after Signal Desk reaches its Phase 2 stopping point.

## The 12 phases

Four stages, twelve phases, two stopping points. Correctness on one machine comes first, then the agent-era features that make Chronos relevant now, then proof at scale and shipping.

&#91;embedded content: Chronos roadmap · 12 phases, 2 stopping points\]

Each row's right-hand text is the gate that ends the phase. The highlighted stage holds the agent features (phases 7–9), the part most portfolio workflow engines don't have.

## Phase details

Every phase ends with something you can demo or measure. Commit the proof (test, script or screenshot) to the repo so a reviewer can rerun it.

| # | Phase | What you build | Proof at the end |
| --- | --- | --- | --- |
| 1 | Design doc and foundations | RFC-style design doc, first ADRs, Go repo layout, `goose` migrations, Docker Compose, GitHub Actions (lint, `go test -race`, Testcontainers) | CI green on every push; design doc in `docs/` |
| 2 | Core state machine | Workflow JSON + DAG validation, execution and step states, gapless `history_event` sequence, single-process runner, property tests | A 5-step workflow with a parallel branch completes; property tests pass |
| 3 | Distributed dispatch | Task table, `SKIP LOCKED` claims, long-poll with `LISTEN/NOTIFY`, task queues and priorities, Go worker SDK | 20 workers sustain about 1,000 tasks/s locally, measured |
| 4 | Leases and fencing | Heartbeats, lease sweeper, fencing tokens, two server instances | Kill a worker mid-step: the task finishes elsewhere; a late "zombie" result is rejected |
| 5 | Retries, timers, signals | Backoff with jitter, retryable vs permanent errors, durable timers, signals, deadlines, `Clock` interface for tests | A 24-hour wait (test clock) survives a restart and fires exactly once |
| 6 | Side-effect safety | Idempotency keys + demo payment service, Saga compensation, API `Idempotency-Key`, workflow versioning (in-flight runs keep their version) | **Stopping point 1 (MVP):** duplicate deliveries never double-charge; a failed saga refunds once |
| 7 | AI agent workloads | LLM step type: honour `429`/`Retry-After`, per-provider concurrency limits, token and cost accounting per run; large payloads stored in MinIO/S3 by reference; cached step results so a crash never re-pays for finished LLM calls; approvals that expire and re-check facts before irreversible steps | A refund or research agent (Claude or Gemini) is killed mid-run and resumes without repeating finished LLM calls; its token spend is recorded |
| 8 | Python SDK and MCP server | Python worker SDK; an MCP server exposing start, status, history and signal; an example agent built with a Python agent framework running as a Chronos workflow | Claude Desktop (or any MCP client) starts a workflow, inspects it and approves a human step through MCP |
| 9 | Observability and UI | OpenTelemetry traces (one span per attempt, LLM spans with model and token counts), Prometheus metrics, Grafana dashboard with SLOs, React UI: execution list, step graph, attempt timeline, cost view, retry and cancel | An operator finds a failed step, its error and its LLM cost from the UI in under a minute |
| 10 | Chaos and benchmarks | Load generator, kill and partition scripts with Toxiproxy, SQL invariant checker, `pprof` profiling, latency and throughput curves, breaking-point test | **Stopping point 2:** 100,000 workflows under chaos with 0 lost, 0 duplicate side effects; results published |
| 11 | Kubernetes, cloud and security | Helm chart on kind, then GKE Autopilot; KEDA autoscaling on queue depth; SIGTERM graceful shutdown; Chaos Mesh; Cloud SQL HA failover test; Terraform; GitHub Actions deploy via OIDC (no static keys); signed images (cosign) and an SBOM; per-tenant API keys and quotas | A 50,000-workflow surge scales workers up and down, and a live database failover, both pass the invariant checker |
| 12 | Ship and tell the story | v1.0 release with GoReleaser, README with results and failure model, docs site, blog post, 3-minute demo video, Signal Desk backtests running on Chronos, resume bullets, mock system-design interview | Public repo, tagged release, demo video and blog post, all linked from your resume |

## What recruiters look for

Backend, infra and AI-engineering postings in 2026 keep asking for the same things: production-grade systems in a mainstream language, Kubernetes and infrastructure-as-code, CI/CD, observability, and increasingly AI integration such as MCP. Most of all, they want proof that you own a system end to end. Each phase is chosen to give you evidence for one of these.

| What they screen for | Where Chronos proves it | What to show them |
| --- | --- | --- |
| Go and concurrency | 3, 4, 5 | Goroutine-based dispatcher, race-detector-clean tests |
| Distributed systems under failure | 4, 6, 10 | Leases, fencing, idempotency; the chaos invariants |
| AI and agent infrastructure | 7, 8 | Durable LLM steps, rate limits, cost tracking, MCP server |
| Python | 8 | A published Python SDK and an agent example |
| Kubernetes, Terraform, cloud | 11 | Helm chart, KEDA, GKE + Cloud SQL via Terraform |
| CI/CD and testing | 1 onward | GitHub Actions with Testcontainers and nightly chaos |
| Observability and SRE | 9, 10 | OpenTelemetry traces, Grafana SLO dashboard, profiling |
| Performance with numbers | 3, 10 | p50/p95/p99, tasks/s, the measured breaking point |
| Security and supply chain | 11 | OIDC deploys, signed images, SBOM, tenant quotas |
| Written communication | 1, 12 | Design doc, ADRs, blog post |
| Shipping and ownership | 12 | Tagged release, docs, demo video, a real user (Signal Desk) |

**Resume line to aim for:** Built Chronos, a Go durable-execution engine for AI agents on Postgres. It survived 100,000 workflows with workers, coordinators and the database failing under chaos, with 0 lost runs and 0 duplicate side effects, at N tasks/s. Deployed on GKE with KEDA autoscaling, and drivable by agents through MCP.

## Sources

- [Ignoring durability in agent workflows](https://www.thoughtworks.com/en-ca/radar/techniques/ignoring-durability-in-agent-workflows) — Thoughtworks Technology Radar, April 2026
- [Long-horizon agents and durable execution](https://martinfowler.com/articles/durable-execution-agents.html) — Kiran Prakash, martinfowler.com, 10 November 2026
- [Durable Workflow Platforms for AI Agents and LLM Workloads](https://render.com/articles/durable-workflow-platforms-ai-agents-llm-workloads.md) — Render, January 2026 (vendor article)

The recruiter column draws on 2026 backend and infrastructure job postings seen in search results, not a formal survey.
