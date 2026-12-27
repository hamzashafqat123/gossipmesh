from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from gossipmesh.cli import main
from gossipmesh.demo.app import create_app

pytestmark = pytest.mark.processes


@pytest.fixture(scope="module")
def client() -> Iterator[TestClient]:
    with TestClient(create_app(3, 0.3)) as client:
        yield client


def wait_for_agreement(client: TestClient) -> dict[str, object]:
    end = time.monotonic() + 180
    while time.monotonic() < end:
        snapshot: dict[str, object] = client.get("/api/cluster").json()
        if snapshot["agreed"]:
            return snapshot
        time.sleep(0.1)
    raise AssertionError(f"no agreement: {client.get('/api/cluster').json()}")


def test_page_and_docs_are_served(client: TestClient) -> None:
    assert "GossipMesh" in client.get("/").text
    assert client.get("/docs").status_code == 200
    assert client.get("/api/health").json() == {"status": "ok"}


def test_a_kill_shows_up_with_its_detection_times(client: TestClient) -> None:
    wait_for_agreement(client)
    assert client.post("/api/nodes/node-2/kill").status_code == 200
    snapshot = wait_for_agreement(client)
    incident = snapshot["incidents"][0]  # type: ignore[index]
    assert incident["what"] == "killed node-2"
    assert set(incident["noticed"]) == {"node-1", "node-3"}
    assert client.post("/api/nodes/node-2/restart").status_code == 200
    wait_for_agreement(client)


@pytest.mark.parametrize(
    ("path", "body", "status"),
    [
        ("/api/nodes/node-9/kill", None, 404),
        ("/api/nodes/node-1/resume", None, 409),
        ("/api/nodes/node-1/explode", None, 422),
        ("/api/split", {"nodes": []}, 422),
        ("/api/split", {"nodes": ["node-9"]}, 409),
        ("/api/heal", None, 409),
    ],
)
def test_errors_are_problem_json(
    client: TestClient, path: str, body: dict[str, object] | None, status: int
) -> None:
    response = client.post(path, json=body)
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["status"] == status


def test_command_line_node_and_members(capsys: pytest.CaptureFixture[str]) -> None:
    command = [sys.executable, "-m", "gossipmesh", "node", "--bind", "127.0.0.1:0"]
    environment = os.environ | {"GOSSIPMESH_KEY": ""}
    nodes: list[subprocess.Popen[str]] = []
    address = ""
    try:
        for name in ("a", "b"):
            join = ["--join", address] if nodes else []
            process = subprocess.Popen(
                [*command, "--name", name, *join],
                stdout=subprocess.PIPE,
                text=True,
                env=environment,
            )
            nodes.append(process)
            assert process.stdout
            address = process.stdout.readline().split()[-1]
        end = time.monotonic() + 120
        while True:
            assert main(["members", address]) == 0
            lines = capsys.readouterr().out.splitlines()
            if [line.split()[::2] for line in lines] == [["a", "alive"], ["b", "alive"]]:
                break
            assert time.monotonic() < end, lines
            time.sleep(0.1)
    finally:
        for process in nodes:
            process.kill()
            process.communicate()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGTERM to catch")
def test_sigterm_is_a_graceful_leave() -> None:
    process = subprocess.Popen(
        [sys.executable, "-m", "gossipmesh", "node", "--name", "a", "--bind", "127.0.0.1:0"],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert process.stdout
    process.stdout.readline()
    process.terminate()
    output, _ = process.communicate(timeout=120)
    assert "a left the cluster" in output
    assert process.returncode == 0


def test_simulate_reports_and_errors_are_short(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["simulate", "--seeds", "2", "--nodes", "3"]) == 0
    assert "2 schedules, 0 broken" in capsys.readouterr().out
    assert main(["members", "nonsense"]) == 1
    assert "expected host:port" in capsys.readouterr().err
