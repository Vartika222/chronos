import os
import signal
import threading
import time
import uuid

import pytest

from chronos import Client, HTTPError, LeaseLost, NonRetryable, RetryAfter, Task, Usage, Worker

TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT", "COMPENSATION_FAILED"}


@pytest.fixture
def name():
    return "py-" + uuid.uuid4().hex[:8]  # workflow and queue name, unique per test


@pytest.fixture
def worker(client, name):
    stops = []

    def start(handlers, **kw):
        stop = threading.Event()
        stops.append(stop)
        w = Worker(client, f"{name}-w{len(stops)}", [name], handlers, heartbeat=1, **kw)
        threading.Thread(target=w.run, args=(stop,), daemon=True).start()

    yield start
    for s in stops:
        s.set()


def wait(client, run_id, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        x = client.get_execution(run_id)
        if x["status"] in TERMINAL:
            return x
        time.sleep(0.05)
    raise AssertionError(f"execution {run_id} still {x['status']}")


def retry(attempts):
    return {"max_attempts": attempts, "initial_interval_ms": 10, "backoff_coefficient": 1, "max_interval_ms": 10}


def step(id, name, *deps, **kw):
    return {"id": id, "queue": name, "depends_on": list(deps), **kw}


def test_dag_runs_end_to_end(client, name, worker):
    client.register_workflow({"name": name, "steps": [
        step("a", name), step("b", name, "a"), step("c", name, "a"), step("d", name, "b", "c")]})
    worker({
        "a": lambda t: {"n": t.input["n"]},
        "b": lambda t: t.result("a")["n"] + 1,
        "c": lambda t: t.result("a")["n"] * 10,
        "d": lambda t: t.result("b") + t.result("c"),
    }, concurrency=2)
    run = client.start(name, {"n": 4}, idempotency_key=name)
    assert client.start(name, {"n": 4}, idempotency_key=name) == run  # a retried start is the same run
    x = wait(client, run)
    assert x["status"] == "COMPLETED"
    assert x["output"]["d"] == 45
    assert [e["seq"] for e in client.history(run)] == list(range(1, len(client.history(run)) + 1))


def test_remember_replays_calls_after_a_failed_attempt(client, name, worker):
    client.register_workflow({"name": name, "steps": [
        step("agent", name, retry=retry(3))]})
    calls = []

    def llm(i):
        def call():
            calls.append(i)
            return f"answer {i}", Usage(input_tokens=10, output_tokens=5, cost_usd=0.01)
        return call

    def agent(t: Task):
        answers = [t.remember(f"llm-{i}", llm(i)) for i in (1, 2)]
        if t.attempt == 1:
            raise RuntimeError("crashed after two calls")
        return answers + [t.remember("llm-3", llm(3))]

    worker({"agent": agent})
    x = wait(client, client.start(name))
    assert x["status"] == "COMPLETED"
    assert x["output"]["agent"] == ["answer 1", "answer 2", "answer 3"]
    assert calls == [1, 2, 3], "attempt 2 must replay calls 1 and 2, not make them again"
    assert x["usage"] == {"input_tokens": 30, "output_tokens": 15, "cost_usd": pytest.approx(0.03), "calls": 3}


def test_non_retryable_fails_at_once(client, name, worker):
    client.register_workflow({"name": name, "steps": [step("s", name, retry=retry(5))]})

    def bad(t):
        try:
            raise ValueError("card declined")
        except ValueError as e:
            raise NonRetryable("permanent") from e

    worker({"s": bad})
    x = wait(client, client.start(name))
    assert x["status"] == "FAILED"
    assert x["steps"][0]["attempt"] == 1


def test_retry_after_overrides_backoff(client, name, worker):
    client.register_workflow({"name": name, "steps": [step("s", name, retry=retry(2))]})
    seen = []

    def limited(t):
        seen.append(time.monotonic())
        if t.attempt == 1:
            raise RetryAfter("429", 1.0)
        return "ok"

    worker({"s": limited})
    assert wait(client, client.start(name))["status"] == "COMPLETED"
    assert seen[1] - seen[0] >= 0.9


def test_signal_completes_a_wait(client, name, worker):
    client.register_workflow({"name": name, "steps": [
        {"id": "approve", "type": "signal-wait", "signal": "approval"},
        step("publish", name, "approve")]})
    worker({"publish": lambda t: "published" if t.result("approve")["approved"] else "dropped"})
    run = client.start(name)
    time.sleep(0.3)
    assert client.get_execution(run)["status"] == "RUNNING"
    client.signal(run, "approval", {"approved": True}, idempotency_key="once")
    client.signal(run, "approval", {"approved": True}, idempotency_key="once")  # a retry: delivered once
    with pytest.raises(HTTPError, match="409"):
        client.signal(run, "approval", {"approved": False}, idempotency_key="once")
    assert wait(client, run)["output"]["publish"] == "published"


def test_large_output_is_stored_as_a_blob(client, name, worker):
    client.register_workflow({"name": name, "steps": [step("big", name), step("use", name, "big")]})
    worker({"big": lambda t: "x" * 100_000, "use": lambda t: len(t.result("big"))})
    x = wait(client, client.start(name))
    assert "$blob" in x["output"]["big"]
    assert x["output"]["use"] == 100_000
    assert client.resolve(x["output"]["big"]) == "x" * 100_000


def test_stale_token_raises_lease_lost(client, name, worker):
    client.register_workflow({"name": name, "steps": [step("s", name)]})
    got = threading.Event()

    def handler(t):
        t.fencing_token -= 1  # as if a newer attempt had taken the task over
        try:
            t.remember("k", lambda: ("v", Usage()))
        except LeaseLost:
            got.set()
            raise

    worker({"s": handler})
    run = client.start(name)
    assert got.wait(10)
    client.cancel(run)


def test_bad_api_key_is_rejected(client):
    with pytest.raises(HTTPError) as e:
        Client(client.url, "wrong").get_execution(str(uuid.uuid4()))
    assert e.value.status == 401 or not client.api_key  # an open server has no key to get wrong


def test_sigterm_finishes_the_task_in_flight():
    """No server needed: a deploy or scale-down sends SIGTERM to a worker started with a plain run()."""
    reports = []

    class Fake:
        def _do(self, method, path, body=None, headers=None):
            if path.endswith("/complete"):
                reports.append(body)
                return 200, {}
            assert not reports, "polled again after SIGTERM"
            return 200, {"id": 1, "execution_id": "x", "step_id": "a", "activity": "a", "attempt": 1, "fencing_token": 1}

    def handler(t):
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.3)
        return "done"

    Worker(Fake(), "w", ["q"], {"a": handler}).run()
    assert [r["output"] for r in reports] == ["done"]
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL  # put back


def test_schedules_and_conditions(client, name, worker):
    client.register_workflow({"name": name, "steps": [
        step("price", name),
        step("review", name, "price", when={"step": "price", "path": "total", "op": ">", "value": 100}),
        step("ship", name, "price", "review"),
    ]})
    worker({"price": lambda t: {"total": 5}, "review": lambda t: 1 / 0, "ship": lambda t: sorted(t.results)})
    x = wait(client, client.start(name))
    assert x["status"] == "COMPLETED"
    assert x["output"] == {"price": {"total": 5}, "ship": ["price"]}

    first = client.put_schedule(name, name, "@yearly", input={"n": 1})
    assert client.put_schedule(name, name, "@yearly", input={"n": 1}) == first
    client.delete_schedule(name)
    with pytest.raises(HTTPError):
        client.delete_schedule(name)
