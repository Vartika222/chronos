import threading
import time
import uuid

import pytest
from pydantic_ai.models.function import FunctionModel

from agent import FakeLLM, handlers, workflow
from chronos import Worker


@pytest.fixture
def run_agent(client):
    stops = []

    def start(fake: FakeLLM) -> str:
        name = "pyagent-" + uuid.uuid4().hex[:8]  # own workflow and queue: no other test's worker takes its tasks
        client.register_workflow(workflow(name, queue=name))
        stop = threading.Event()
        stops.append(stop)
        w = Worker(client, name, [name], handlers(FunctionModel(fake, model_name="fake")), heartbeat=1)
        threading.Thread(target=w.run, args=(stop,), daemon=True).start()
        run = client.start(name, {"topic": "Postgres as a job queue"})
        wait_step(client, run, "approve", "WAITING")
        client.signal(run, "approval", {"approved": True, "by": "test"})
        return run

    yield start
    for s in stops:
        s.set()


def wait_step(client, run, step, status, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        x = client.get_execution(run)
        if {s["step_id"]: s["status"] for s in x["steps"]}.get(step) == status or x["status"] == status:
            return x
        time.sleep(0.05)
    raise AssertionError(f"{step} never reached {status}: {client.get_execution(run)}")


def test_agent_workflow_completes_after_approval(client, run_agent):
    fake = FakeLLM()
    x = wait_step(client, run_agent(fake), "", "COMPLETED")
    assert x["output"]["publish"]["approved_by"] == "test"
    assert "SKIP LOCKED" in x["output"]["research"]  # the lookup tool ran
    assert fake.calls == 3  # research: tool call + answer; recheck: answer
    assert x["usage"]["calls"] == 3 and x["usage"]["cost_usd"] > 0


def test_retry_replays_saved_model_calls(client, run_agent):
    fake = FakeLLM(fail_at=2)  # research's second request fails after its first was saved
    x = wait_step(client, run_agent(fake), "", "COMPLETED")
    assert {s["step_id"]: s["attempt"] for s in x["steps"]}["research"] == 2
    # 3 answered requests + 1 failed one; without replay the retry would repeat request 1 (5 calls)
    assert fake.calls == 4
    assert x["usage"]["calls"] == 3
