"""A Pydantic AI research agent running as a Chronos workflow:

    research (agent with a lookup tool) -> approve (a human, via a signal; expires after 24h)
      -> recheck (agent: is it still true?) -> publish

Every model request goes through ChronosModel, which saves it in Chronos under the step's lease, so a
worker killed mid-run resumes on another worker without paying again for the requests it finished.

    uv run agent.py register
    uv run agent.py worker --fake                  # or without --fake: Claude Opus 5.5 (ANTHROPIC_API_KEY)
    uv run agent.py start "Postgres as a job queue"
    # then approve from Claude Desktop through chronos-mcp, or: uv run agent.py approve <execution id>
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import os
import threading

from pydantic_ai import Agent
from pydantic_ai.exceptions import ModelHTTPError
from pydantic_ai.messages import ModelMessage, ModelMessagesTypeAdapter, ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models import Model, ModelRequestParameters, infer_model
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.settings import ModelSettings

from chronos import Client, RetryAfter, Task, Usage, Worker

QUEUE = "pyagent"
FAKE_PRICE = (1.0, 5.0)  # USD per million input/output tokens, for the fake model only


def workflow(name: str = "py-research", queue: str = QUEUE) -> dict:
    retry = {"max_attempts": 6, "initial_interval_ms": 1000, "backoff_coefficient": 2, "max_interval_ms": 30_000}
    agent_step = lambda id, *deps: {"id": id, "queue": queue, "provider": "anthropic", "depends_on": list(deps), "retry": retry}  # noqa: E731
    return {"name": name, "steps": [
        agent_step("research"),
        {"id": "approve", "type": "signal-wait", "signal": "approval", "timeout_ms": 24 * 3600 * 1000, "depends_on": ["research"]},
        agent_step("recheck", "approve"),  # facts can go stale while a human decides
        {"id": "publish", "queue": queue, "depends_on": ["recheck"]},
    ]}


class ChronosModel(WrapperModel):
    """Saves each model request of one step's attempt in Chronos and replays saved ones on a retry.
    Keys are the request's position in the run ("llm-1", "llm-2", ...): an agent replaying the same
    responses makes the same requests in the same order."""

    def __init__(self, task: Task, wrapped: Model):
        super().__init__(wrapped)
        self.task = task
        self._n = itertools.count(1)

    async def request(self, messages: list[ModelMessage], model_settings: ModelSettings | None,
                      model_request_parameters: ModelRequestParameters) -> ModelResponse:
        key = f"llm-{next(self._n)}"
        if key in self.task.memo:
            return _load(self.task.memo[key])
        try:
            resp = await self.wrapped.request(messages, model_settings, model_request_parameters)
        except ModelHTTPError as e:
            if e.status_code == 429:
                # shortcut: Pydantic AI drops the Retry-After header, so wait 30s; read it if 429s get frequent
                raise RetryAfter(f"{e.model_name} rate limited", 30) from e
            raise
        saved = await asyncio.to_thread(self.task.remember, key, lambda: (_dump(resp), _usage(resp)))
        return _load(saved)  # another attempt's response, if it saved first


def _dump(r: ModelResponse) -> dict:
    return ModelMessagesTypeAdapter.dump_python([r], mode="json")[0]


def _load(v: dict) -> ModelResponse:
    return ModelMessagesTypeAdapter.validate_python([v])[0]


def _usage(r: ModelResponse) -> Usage:
    u = r.usage
    try:
        cost = float(r.cost().total_price)
    except (LookupError, ImportError, ValueError):  # a model genai-prices doesn't know, e.g. the fake
        cost = (u.input_tokens * FAKE_PRICE[0] + u.output_tokens * FAKE_PRICE[1]) / 1e6
    return Usage(input_tokens=u.input_tokens, output_tokens=u.output_tokens, cost_usd=cost, model=r.model_name or "")


def lookup(topic: str) -> str:
    """Look up what is known about a topic."""
    return f"{topic}: SKIP LOCKED lets many workers claim rows without blocking each other."


class FakeLLM:
    """A deterministic stand-in for a model: first asks for the lookup tool, then answers.
    `calls` counts requests that reached the "provider"; `fail_at` makes that call raise once."""

    def __init__(self, fail_at: int = 0):
        self.calls = 0
        self.fail_at = fail_at
        self._lock = threading.Lock()

    def __call__(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        with self._lock:
            self.calls += 1
            if self.calls == self.fail_at:
                raise RuntimeError("provider connection reset")
        tool_returns = [p.content for m in messages for p in getattr(m, "parts", []) if p.part_kind == "tool-return"]
        if not tool_returns and info.function_tools:
            prompt = next(p.content for p in messages[0].parts if p.part_kind == "user-prompt")
            return ModelResponse(parts=[ToolCallPart("lookup", {"topic": prompt[-60:]})])
        return ModelResponse(parts=[TextPart("Finding: " + "; ".join(map(str, tool_returns or ["still true"])))])


def handlers(model: Model) -> dict:
    research = Agent(tools=[lookup], instructions="Research the topic with the lookup tool, then state one finding.")
    recheck = Agent(instructions="Say whether the finding is still true today.")

    def run(agent: Agent, prompt: str, t: Task) -> str:
        return asyncio.run(agent.run(prompt, model=ChronosModel(t, model))).output

    return {
        "research": lambda t: run(research, f"Topic: {t.input['topic']}", t),
        "recheck": lambda t: run(recheck, f"Is this still true? {t.result('research')}", t),
        "publish": lambda t: {"published": t.result("recheck"), "approved_by": (t.result("approve") or {}).get("by", "")},
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["register", "worker", "start", "approve", "status"])
    p.add_argument("arg", nargs="?", help="start: the topic; approve/status: the execution id")
    p.add_argument("--fake", action="store_true", help="worker: use the offline fake model")
    p.add_argument("--id", default=f"py-{os.getpid()}", help="worker: worker id")
    a = p.parse_args()
    c = Client(os.environ.get("CHRONOS_URL", "http://localhost:8080"), os.environ.get("CHRONOS_API_KEY", ""))
    if a.command == "register":
        print("registered py-research version", c.register_workflow(workflow()))
    elif a.command == "worker":
        model = FunctionModel(FakeLLM(), model_name="fake") if a.fake else "anthropic:claude-opus-5-5"
        Worker(c, a.id, [QUEUE], handlers(infer_model(model)), concurrency=4).run()
    elif a.command == "start":
        print(c.start("py-research", {"topic": a.arg or "Postgres as a job queue"}))
    elif a.command == "approve":
        c.signal(a.arg, "approval", {"approved": True, "by": "cli"}, idempotency_key="approve-" + a.arg)
    else:
        print(json.dumps(c.get_execution(a.arg), indent=2))


if __name__ == "__main__":
    main()
