"""Python client and worker SDK for a Chronos server. Standard library only.

    c = Client("http://localhost:8080")
    c.register_workflow({"name": "hello", "steps": [{"id": "greet", "queue": "py"}]})
    run = c.start("hello", {"name": "Ada"})
    Worker(c, "w1", ["py"], {"greet": lambda t: {"hi": t.input["name"]}}).run()
"""

from __future__ import annotations

import json
import logging
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

__all__ = ["Client", "HTTPError", "Task", "Usage", "Worker", "NonRetryable", "RetryAfter", "LeaseLost"]

log = logging.getLogger("chronos")

_MAX_OUTPUT = (32 << 20) - 1024  # what the server accepts in a report, less room for the fields around the output


class HTTPError(Exception):
    """A non-2xx response from the server."""

    def __init__(self, status: int, body: str):
        super().__init__(f"chronos: HTTP {status}: {body}")
        self.status = status
        self.body = body


class NonRetryable(Exception):
    """Raise (or raise from) this so the step fails at once instead of being retried."""


class RetryAfter(Exception):
    """Raise this so the step is retried after `seconds` instead of its backoff, e.g. on a 429.
    The attempt still counts toward max_attempts."""

    def __init__(self, message: str, seconds: float):
        super().__init__(message)
        self.seconds = seconds


class LeaseLost(Exception):
    """A newer attempt owns this task; the handler's work will be thrown away."""


@dataclass
class Usage:
    """What one call cost. remember() saves it with the call's result."""

    input_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    model: str = ""  # shown in the cost view and on LLM trace spans


class Client:
    """Talks to the Chronos REST API."""

    def __init__(self, url: str, api_key: str = "", timeout: float = 45.0):
        self.url = url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout  # long-polls wait up to 30s

    def _do(self, method: str, path: str, body: Any = None, headers: dict | None = None) -> tuple[int, Any]:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.url + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if self.api_key:
            req.add_header("Authorization", "Bearer " + self.api_key)
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            raise HTTPError(e.code, e.read(4096).decode(errors="replace").strip()) from None

    def register_workflow(self, workflow: dict) -> int:
        """Registers a definition and returns its version."""
        return self._do("POST", "/v1/workflows", workflow)[1]["version"]

    def start(self, workflow: str, input: Any = None, idempotency_key: str = "", timeout: float = 0) -> str:
        """Starts the latest version of workflow and returns the execution id. Repeating a start with
        the same idempotency key returns the same execution. timeout > 0 (seconds): the execution ends
        as TIMED_OUT if still running after it."""
        body: dict[str, Any] = {"input": input}
        if timeout > 0:
            body["timeout_ms"] = int(timeout * 1000)
        return self._do("POST", f"/v1/workflows/{_seg(workflow)}/executions", body, _idem(idempotency_key))[1]["id"]

    def signal(self, execution_id: str, name: str, payload: Any = None, idempotency_key: str = "") -> None:
        """Delivers a named signal: the first signal-wait step waiting for it completes with payload
        as its output, or the signal is buffered until one waits."""
        self._do("POST", f"/v1/executions/{_seg(execution_id)}/signals", {"name": name, "payload": payload}, _idem(idempotency_key))

    def put_schedule(self, name: str, workflow: str, cron: str, input: Any = None, timeout: float = 0) -> str:
        """Creates or replaces the schedule that starts workflow's latest version at each time cron names,
        and returns when it next will (ISO 8601). cron is "0 9 * * *" or "@daily", in UTC, or in another zone
        with "CRON_TZ=Asia/Kolkata 0 9 * * *". Putting the same schedule again changes nothing."""
        body = {"workflow": workflow, "cron": cron, "input": input, "timeout_ms": int(timeout * 1000)}
        return self._do("PUT", f"/v1/schedules/{_seg(name)}", body)[1]["next_at"]

    def delete_schedule(self, name: str) -> None:
        """Stops a schedule. Runs it already started go on."""
        self._do("DELETE", f"/v1/schedules/{_seg(name)}")

    def get_execution(self, execution_id: str) -> dict:
        return self._do("GET", f"/v1/executions/{_seg(execution_id)}")[1]

    def history(self, execution_id: str) -> list[dict]:
        return self._do("GET", f"/v1/executions/{_seg(execution_id)}/history")[1]

    def cancel(self, execution_id: str) -> None:
        self._do("POST", f"/v1/executions/{_seg(execution_id)}/cancel")

    def blob(self, blob_id: str) -> Any:
        """A large step output stored by the server, by the id in its {"$blob": id} reference."""
        return self._do("GET", f"/v1/blobs/{_seg(blob_id)}")[1]

    def resolve(self, value: Any) -> Any:
        """value, or, if it is a {"$blob": id} reference to a large output, the output itself."""
        if isinstance(value, dict) and isinstance(value.get("$blob"), str) and value["$blob"]:
            return self.blob(value["$blob"])
        return value


def _seg(s: str) -> str:
    return urllib.parse.quote(s, safe="")  # a caller's id can't reach another endpoint


def _idem(key: str) -> dict | None:
    return {"Idempotency-Key": key} if key else None


@dataclass
class Task:
    """One attempt at one step, handed to a handler."""

    id: int
    fencing_token: int
    execution_id: str
    step_id: str
    activity: str
    attempt: int
    idempotency_key: str = ""  # pass to external calls; same on every retry of this step
    compensates: str = ""  # on a compensation: the step to undo
    input: Any = None
    results: dict[str, Any] = field(default_factory=dict)
    memo: dict[str, Any] = field(default_factory=dict)  # calls saved by earlier attempts; use remember()
    lease_lost: threading.Event = field(default_factory=threading.Event)  # set when a newer attempt owns the task
    _client: Client | None = None
    _mu: threading.Lock = field(default_factory=threading.Lock)

    @classmethod
    def _from(cls, d: dict, client: Client) -> Task:
        return cls(
            id=d["id"], fencing_token=d["fencing_token"], execution_id=d["execution_id"], step_id=d["step_id"],
            activity=d["activity"], attempt=d["attempt"], idempotency_key=d.get("idempotency_key", ""),
            compensates=d.get("compensates", ""), input=d.get("input"), results=d.get("results") or {},
            memo=d.get("memo") or {}, _client=client,
        )

    def result(self, step: str) -> Any:
        """The output of a completed step this one depends on, fetched if it was stored as a blob."""
        if step not in self.results:
            raise KeyError(f"chronos: step {step!r} has no result")
        return self._client.resolve(self.results[step])

    def remember(self, key: str, call: Callable[[], tuple[Any, Usage]]) -> Any:
        """The value this step saved under key on an earlier attempt, or else runs call, saves its
        (JSON-able) value and usage, and returns the saved value. Wrap each expensive call that should
        never be paid for twice, such as an LLM request. Keys must come out the same on every attempt,
        e.g. "llm-1", "llm-2" in call order. Raises LeaseLost if a newer attempt owns the task."""
        with self._mu:
            if key in self.memo:
                return self.memo[key]
        value, usage = call()
        try:
            saved = self._client._do("POST", f"/v1/tasks/{self.id}/memo", {
                "fencing_token": self.fencing_token, "key": key, "value": value, "usage": asdict(usage)})[1]["value"]
        except HTTPError as e:
            if e.status == 409:
                self.lease_lost.set()
                raise LeaseLost(f"chronos: save {key!r}: lease lost") from e
            raise
        with self._mu:
            self.memo[key] = saved
        return saved  # another attempt's value, if it saved first


Handler = Callable[[Task], Any]


class Worker:
    """Polls queues and runs handlers keyed by activity name, `concurrency` at a time, in threads.

    Python threads cannot be killed, so a handler whose lease is lost keeps running until it returns;
    check task.lease_lost in long loops. Its result is then dropped, and remember() raises LeaseLost."""

    def __init__(self, client: Client, id: str, queues: list[str], handlers: dict[str, Handler],
                 concurrency: int = 1, heartbeat: float = 10.0, drain: float = 20.0):
        if not id or not queues:
            raise ValueError("chronos: worker needs an id and queues")
        self.client, self.id, self.queues, self.handlers = client, id, queues, handlers
        self.concurrency = max(concurrency, 1)
        self.heartbeat = heartbeat  # seconds; must be well under the server's lease TTL (30s)
        self.drain = drain  # seconds a task in flight may keep running after stop

    def run(self, stop: threading.Event | None = None) -> None:
        """Polls until stop is set (or forever). After stop, polls end within the long-poll wait, and a
        task in flight still reports if it finishes within `drain` seconds. After that run returns; the
        task goes to another worker once this process has exited and its lease expired.

        Without a stop of your own, SIGTERM (a deploy, a scale-down) is one, if run is called in the
        main thread and the program doesn't handle SIGTERM itself."""
        if stop is None:
            stop = threading.Event()
            if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGTERM) is signal.SIG_DFL:
                signal.signal(signal.SIGTERM, lambda *_: stop.set())
                try:
                    return self.run(stop)
                finally:
                    signal.signal(signal.SIGTERM, signal.SIG_DFL)
        threads = [threading.Thread(target=self._loop, args=(stop,), daemon=True) for _ in range(self.concurrency)]
        for t in threads:
            t.start()
        while not stop.is_set():
            time.sleep(0.1)  # not stop.wait(): the SIGTERM handler runs in this thread and could deadlock on its lock
        deadline = time.monotonic() + self.drain
        for t in threads:
            t.join(max(deadline - time.monotonic(), 0))
        if any(t.is_alive() for t in threads):
            log.warning("stopped with a task still running after %gs; it runs again once its lease expires", self.drain)

    def _loop(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                status, body = self.client._do("POST", "/v1/tasks/poll",
                                               {"worker_id": self.id, "queues": self.queues, "wait_ms": 5000})
            except Exception as e:  # noqa: BLE001 — server down or restarting: keep trying
                log.warning("poll failed: %s", e)
                stop.wait(1)
                continue
            if status == 204 or body is None:
                continue
            self._run(Task._from(body, self.client))

    def _run(self, t: Task) -> None:
        done = threading.Event()
        threading.Thread(target=self._heartbeat, args=(t, done), daemon=True).start()
        try:
            report = self._handle(t)
            if t.lease_lost.is_set():
                log.warning("lease lost; abandoning result (task %d, step %s)", t.id, t.step_id)
            else:
                self._report(t, report)
        finally:
            done.set()  # only now: a slow report must not outlive the lease

    def _handle(self, t: Task) -> dict[str, Any]:
        """Runs the handler and returns what to report."""
        report: dict[str, Any] = {"fencing_token": t.fencing_token}
        try:
            h = self.handlers.get(t.activity)
            if h is None:
                raise NonRetryable(f"no handler for activity {t.activity!r}")
            output = h(t)
        except BaseException as e:  # noqa: BLE001 — a handler's failure, sys.exit() included, is the step's failure
            report["error"] = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            report["non_retryable"] = _caused_by(e, NonRetryable) is not False
            if (ra := _caused_by(e, RetryAfter)) is not False:
                report["retry_after_ms"] = int(ra.seconds * 1000)
            return report
        try:
            if (size := len(json.dumps(output, allow_nan=False))) > _MAX_OUTPUT:
                raise ValueError(f"{size} bytes, the limit is 32 MiB")
        except Exception as e:  # noqa: BLE001 — whatever a value's encoding raises
            return self._unsendable(t, e)
        return report | {"output": output}

    @staticmethod
    def _unsendable(t: Task, why: Exception) -> dict[str, Any]:
        """Fails the step for good: the handler has done its work, and running it again would repeat
        its side effects and end the same way."""
        return {"fencing_token": t.fencing_token, "error": f"output can't be sent: {why}", "non_retryable": True}

    def _report(self, t: Task, report: dict[str, Any]) -> None:
        # Retry transient failures; a lost report is safe (the lease expires and the step reruns).
        for attempt in range(1, 4):
            try:
                self.client._do("POST", f"/v1/tasks/{t.id}/complete", report)
                return
            except Exception as e:  # noqa: BLE001 — must not end the worker's thread
                status = e.status if isinstance(e, HTTPError) else 0
                if status in (400, 413) and "output" in report:
                    return self._report(t, self._unsendable(t, e))
                if 400 <= status < 500 or attempt == 3:
                    log.warning("report failed: %s", e)
                    return
            time.sleep(attempt * 0.5)

    def _heartbeat(self, t: Task, done: threading.Event) -> None:
        while not done.wait(self.heartbeat):
            try:
                self.client._do("POST", f"/v1/tasks/{t.id}/heartbeat", {"fencing_token": t.fencing_token})
            except HTTPError as e:
                if e.status == 409:
                    t.lease_lost.set()  # a newer attempt owns this task now
                    return
                log.warning("heartbeat failed: %s", e)
            except Exception as e:  # noqa: BLE001 — a dropped connection must not end the heartbeats
                log.warning("heartbeat failed: %s", e)


def _caused_by(e: BaseException | None, kind: type) -> Any:
    """The first exception of kind in e's cause/context chain, or False."""
    while e is not None:
        if isinstance(e, kind):
            return e
        e = e.__cause__ or e.__context__
    return False
