import os

import pytest

from chronos import Client


@pytest.fixture(scope="session")
def client():
    if not os.environ.get("CHRONOS_URL"):
        pytest.skip("set CHRONOS_URL to a running chronos-server")
    return Client(os.environ["CHRONOS_URL"], os.environ.get("CHRONOS_API_KEY", ""))
