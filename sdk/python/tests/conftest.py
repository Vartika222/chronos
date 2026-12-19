"""Tests run against a real chronos-server: CHRONOS_URL if set, else one built from this repo and
started on DATABASE_URL (a migrated or empty Postgres). Without either, they are skipped."""

import os
import pathlib
import socket
import subprocess
import time
import urllib.request

import pytest

from chronos import Client

REPO = pathlib.Path(__file__).resolve().parents[3]


@pytest.fixture(scope="session")
def client(tmp_path_factory):
    if url := os.environ.get("CHRONOS_URL"):
        yield Client(url, os.environ.get("CHRONOS_API_KEY", ""))
        return
    if not os.environ.get("DATABASE_URL"):
        pytest.skip("set CHRONOS_URL or DATABASE_URL")
    binary = tmp_path_factory.mktemp("bin") / "chronos-server"
    subprocess.run(["go", "build", "-o", str(binary), "./cmd/chronos-server"], cwd=REPO, check=True)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen([str(binary)], env={**os.environ, "ADDR": f"127.0.0.1:{port}", "CHRONOS_API_KEY": "test"},
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            urllib.request.urlopen(url + "/healthz", timeout=1)
            break
        except OSError:
            time.sleep(0.1)
    else:
        proc.kill()
        pytest.fail("chronos-server did not start")
    yield Client(url, "test")
    proc.terminate()
    proc.wait(10)
