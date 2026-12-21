"""The scenarios every SDK's worker must pass: sdk/protocol/scenarios.json. No Chronos server needed."""

import json
import pathlib
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from chronos import Client, NonRetryable, RetryAfter, Worker

SCENARIOS = json.loads((pathlib.Path(__file__).resolve().parents[2] / "protocol" / "scenarios.json").read_text())["scenarios"]


@pytest.mark.parametrize("s", SCENARIOS, ids=lambda s: s["name"])
def test_worker_protocol(s):
    stop, handled = threading.Event(), threading.Event()
    reports, polls, during, reporting = [], [], [], threading.Event()
    replies = s.get("complete", [])

    class Fake(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            status, out = 200, b"{}"
            if self.path.endswith("/poll"):
                polls.append(1)
                if len(polls) == 1:
                    out = json.dumps({"id": 1, "fencing_token": 1, "execution_id": "x", "step_id": "a", "activity": "a", "attempt": 1}).encode()
                else:
                    time.sleep(0.02)
                    status, out = 204, b""
            elif self.path.endswith("/heartbeat"):
                if reporting.is_set():
                    during.append(1)
                status = s.get("heartbeat", 200)
            elif self.path.endswith("/complete"):
                reports.append(body)
                if len(reports) <= len(replies):
                    reply = replies[len(reports) - 1]
                    reporting.set()
                    time.sleep(reply.get("delay_ms", 0) / 1000)
                    reporting.clear()
                    status = reply["status"]
            self.send_response(status)
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    h = s["handler"]

    def handler(t):
        try:
            if h.get("stop"):
                stop.set()
            if h.get("until_lost"):
                assert t.lease_lost.wait(5)
            time.sleep(h.get("sleep_ms", 0) / 1000)
            if n := h.get("return_bytes"):
                return "x" * n
            if h.get("unsendable"):
                return object()
            if "crash" in h:
                raise SystemExit(h["crash"])  # sys.exit() in a handler must not take the worker with it
            if "error" in h:
                e = RuntimeError(h["error"])
                if h.get("non_retryable"):
                    e = NonRetryable(h["error"])
                if ms := h.get("retry_after_ms"):
                    raise RetryAfter(h["error"], ms / 1000)
                raise e
            return h["return"]
        finally:
            handled.set()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    kw = {}
    if ms := s.get("heartbeat_ms"):
        kw["heartbeat"] = ms / 1000
    if ms := s.get("drain_ms"):
        kw["drain"] = ms / 1000
    want = s.get("reports", [])
    began = time.monotonic()
    run = threading.Thread(target=Worker(Client(f"http://127.0.0.1:{server.server_port}"), "w", ["q"], {"a": handler}, **kw).run,
                           args=(stop,), daemon=True)
    try:
        run.start()
        if not h.get("stop"):
            deadline = time.monotonic() + 10
            while not (handled.is_set() and len(reports) >= len(want) and len(polls) > 1):
                assert time.monotonic() < deadline, f"stuck: {len(polls)} polls, reports {str(reports)[:300]}"
                time.sleep(0.01)
            stop.set()
        run.join(10)
        assert not run.is_alive(), "worker did not stop"
        if ms := s.get("returns_within_ms"):
            assert time.monotonic() - began < ms / 1000
            return  # what becomes of the unfinished task is up to the SDK
        assert len(reports) == len(want), str(reports)[:300]
        for got, exp in zip(reports, want):
            assert ("error" in got) == exp["failed"], str(got)[:300]
            assert exp.get("error_contains", "") in got.get("error", "")
            assert got.get("non_retryable", False) == exp.get("non_retryable", False)
            assert got.get("retry_after_ms", 0) == exp.get("retry_after_ms", 0)
            if not exp["failed"]:
                assert got["output"] == exp["output"]
        assert len(during) >= s.get("heartbeats_during_report", 0)
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
