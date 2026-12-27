from __future__ import annotations

import os
import random
import threading
import time
from collections.abc import Iterator

import pytest


@pytest.fixture(autouse=True, scope="session")
def stalls() -> Iterator[None]:
    """With GOSSIPMESH_TEST_STALLS=1, freeze the test process again and again.

    One long call into C keeps Python's global lock, so nothing else in the process can run,
    as on an overloaded machine.
    """
    if os.environ.get("GOSSIPMESH_TEST_STALLS") != "1":
        yield
        return
    stop = threading.Event()

    def stall() -> None:
        while not stop.wait(random.uniform(0.1, 0.6)):
            end = time.monotonic() + random.uniform(0.1, 0.8)
            while time.monotonic() < end:
                sum(range(4_000_000))

    thread = threading.Thread(target=stall, daemon=True)
    thread.start()
    yield
    stop.set()
    thread.join()
