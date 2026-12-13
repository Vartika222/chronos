# ADR 0006: An agent run is one step that saves each LLM call, not one step per call

**Status:** accepted · 2026-12-13

## Context

Phase 7 requires that an agent killed mid-run resumes without paying again for LLM calls it already finished. Chronos workflows are fixed DAGs registered up front, but an agent decides at run time how many calls it makes and which tools to use. Completed step outputs are already durable, so one step per call would need no new engine code, but only fixed pipelines fit that shape: an agent loop does not.

## Decision

- An agent loop runs as one activity step. Its worker saves each expensive call's result under a key that comes out the same on every attempt (`llm-1`, `llm-2`, … in call order) with `POST /v1/tasks/{id}/memo`; the Go SDK's `chronos.Remember` wraps this.
- A retried attempt receives the step's saved calls in `Task.Memo` at claim, so it replays them and pays only for the call it was cut off in.
- Saving needs the current lease (fencing token), like a heartbeat. The first save of a key wins and is returned to every later save of it, so all attempts agree on one result.
- Each saved call records its usage (tokens, cost). An execution's usage is the sum over its saved calls, which counts calls made by an attempt that died before reporting.

## Consequences

- Handlers must call in a deterministic order: the same key on every attempt must mean the same call. A loop that branches on a saved result stays deterministic, because the result is replayed.
- A call in flight when its worker dies is paid for twice at most once per lost attempt. The chaos script allows exactly that and no more.
- Saved calls ride in every claim of their step. shortcut: a very long agent run makes large claims; page them or store them as blobs if runs grow past a few hundred calls.
- Usage reported outside `Remember` is not recorded. Every paid call should go through it.
