"""Real node processes that are killed, frozen, cut off and restarted.

The machine may be slow, so nothing is asserted about seconds here. The times are measured by
`benchmarks/measure.py processes`.
"""

from __future__ import annotations

import random
from collections.abc import Iterator

import pytest

from gossipmesh.demo.cluster import ClusterError, LocalCluster

pytestmark = pytest.mark.processes
PATIENCE = 180.0


@pytest.fixture
def cluster() -> Iterator[LocalCluster]:
    cluster = LocalCluster(6, probe_interval=0.3)
    cluster.start()
    try:
        settle(cluster)
        yield cluster
    finally:
        cluster.close()


def settle(cluster: LocalCluster) -> None:
    assert cluster.wait_for(cluster.agreed, PATIENCE), cluster.snapshot()


def noticed(cluster: LocalCluster) -> None:
    """Every node that can has noticed the last thing that was done."""
    incident = cluster.incidents[-1]
    assert cluster.wait_for(lambda: not incident.open, PATIENCE), cluster.snapshot()
    assert incident.watchers
    assert not incident.overtaken


def state(cluster: LocalCluster, node: str, about: str) -> str:
    return cluster.workers[node].states[about][0]


def test_killed_processes_are_noticed_by_all_and_come_back(cluster: LocalCluster) -> None:
    rng = random.Random()
    for _ in range(3):
        name = rng.choice(cluster.names)
        cluster.kill(name)
        noticed(cluster)
        settle(cluster)
        cluster.restart(name)
        noticed(cluster)
        settle(cluster)


def test_two_killed_at_the_same_time(cluster: LocalCluster) -> None:
    cluster.kill("node-1")
    cluster.kill("node-4")
    settle(cluster)
    for survivor in ("node-2", "node-3", "node-5", "node-6"):
        assert state(cluster, survivor, "node-1") == "dead"
        assert state(cluster, survivor, "node-4") == "dead"


def test_a_frozen_process_is_given_up_and_recovers(cluster: LocalCluster) -> None:
    cluster.pause("node-3")
    noticed(cluster)
    cluster.resume("node-3")
    noticed(cluster)
    settle(cluster)


def test_a_split_and_its_end(cluster: LocalCluster) -> None:
    cluster.split(["node-1", "node-2", "node-3"])
    noticed(cluster)
    cluster.heal()
    noticed(cluster)
    settle(cluster)


def test_a_process_that_leaves_is_not_called_dead(cluster: LocalCluster) -> None:
    cluster.leave("node-5")
    noticed(cluster)
    others = [name for name in cluster.names if name != "node-5"]
    assert cluster.wait_for(
        lambda: all(state(cluster, name, "node-5") == "left" for name in others), PATIENCE
    )
    assert cluster.wait_for(lambda: cluster.workers["node-5"].status == "stopped", PATIENCE)
    cluster.restart("node-5")
    noticed(cluster)
    settle(cluster)


def test_controls_that_make_no_sense_are_refused(cluster: LocalCluster) -> None:
    with pytest.raises(ClusterError):
        cluster.resume("node-1")
    with pytest.raises(ClusterError):
        cluster.restart("node-1")
    with pytest.raises(ClusterError):
        cluster.heal()
    with pytest.raises(ClusterError):
        cluster.split(cluster.names)
    with pytest.raises(KeyError):
        cluster.kill("nobody")
