"""The guarantees, checked on whole clusters in simulated time."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from gossipmesh.rules import State
from gossipmesh.schedules import run_schedule
from gossipmesh.settings import Settings
from gossipmesh.simulator import Conditions, Simulation, Violation


def cluster(size: int, seed: int = 1, settings: Settings | None = None) -> Simulation:
    simulation = Simulation(seed, settings)
    for number in range(size):
        simulation.start(f"n{number}", ["n0"] if number else [])
    simulation.run_until_agreed(120)
    return simulation


@pytest.mark.parametrize("block", range(8))
def test_random_schedules(block: int) -> None:
    """Crashes, restarts, pauses, splits, loss, delay and duplicates, in clusters of any size.

    The simulator checks the detection bound at every change, and that all nodes agree on the
    truth in the end.
    """
    noticed = sum(run_schedule(seed).detections for seed in range(block * 12, block * 12 + 12))
    assert noticed > 0


@pytest.mark.parametrize("seed", range(4))
def test_random_schedules_with_fifty_nodes(seed: int) -> None:
    assert run_schedule(seed, nodes=50).detections > 0


@pytest.mark.parametrize("size", [2, 3, 10, 50])
def test_the_bound_holds_without_any_gossip(size: int) -> None:
    """Every node has to find the crash on its own. This is what the bound promises."""
    settings = Settings(gossip_factor=0)
    slowest = 0.0
    for seed in range(4 if size == 50 else 12):
        simulation = cluster(size, seed, settings)
        simulation.conditions = Conditions(sync_failure=1.0)
        simulation.run_until(simulation.now + 3 + seed * 1.7)
        simulation.crash("n1")
        simulation.run_until(simulation.now + simulation.bound + 0.001)
        simulation.check_bound()
        assert len(simulation.tally.detections) == size - 1
        slowest = max(slowest, *(d.seconds for d in simulation.tally.detections))
    # The bound is not just generous: without its slack for doubt it would be close.
    assert slowest > 0.5 * simulation.bound - settings.suspicion_timeout(size)


def test_a_crash_is_noticed_by_everyone_despite_heavy_loss() -> None:
    simulation = cluster(20)
    simulation.conditions = Conditions(loss=0.4, sync_failure=0.4, duplicate=0.2, spike=0.1)
    for name in ("n3", "n4", "n5"):
        simulation.crash(name)
    simulation.run_until(simulation.now + 2 * simulation.bound)
    simulation.check_bound()
    for node in simulation.running():
        for name in ("n3", "n4", "n5"):
            record = node.membership.get(name)
            assert record and record.state.gone


def test_wrong_suspicions_happen_and_are_taken_back() -> None:
    simulation = cluster(20)
    simulation.conditions = Conditions(loss=0.35)
    simulation.run_until(simulation.now + 200)
    assert simulation.tally.false_suspicions > 50
    simulation.conditions = Conditions()
    simulation.run_until_agreed(60)


def test_a_paused_node_is_declared_dead_and_comes_back() -> None:
    simulation = cluster(8)
    simulation.pause("n3")
    simulation.run_until(simulation.now + 60)
    held = simulation.nodes["n0"].membership.get("n3")
    assert held and held.state is State.DEAD
    simulation.resume("n3")
    simulation.run_until_agreed(30)
    others = [change for node, change in simulation.log if node == "n3" and change.at > 60]
    assert not [change for change in others if change.after.state is State.DEAD]


@pytest.mark.parametrize("size", [2, 9, 50])
def test_both_halves_of_a_split_find_each_other_again(size: int) -> None:
    """Everyone joined through n0, which is no longer there, so seeds cannot help."""
    simulation = cluster(size + 1)
    simulation.crash("n0")
    simulation.run_until_agreed(simulation.bound)
    half = [f"n{number}" for number in range(1, size // 2 + 1)]
    simulation.split([half])
    simulation.run_until(simulation.now + 2 * simulation.bound)
    assert simulation.nodes["n1"].membership.size == len(half)
    simulation.heal()
    simulation.run_until_agreed(120)


@pytest.mark.parametrize("away", [0.01, 3.0, 60.0])
@pytest.mark.parametrize("moves", [False, True])
def test_a_restarted_node_comes_back_under_its_name(away: float, moves: bool) -> None:
    """Before anyone noticed, while it is suspected, and after it was declared dead."""
    simulation = cluster(6)
    for _ in range(3):
        simulation.crash("n2")
        simulation.run_until(simulation.now + away)
        simulation.start("n2", ["n0"], simulation.new_address() if moves else None)
        simulation.run_until_agreed(90)


def test_restarting_everyone_at_once() -> None:
    """Old deaths with high incarnations are still around when the new nodes start at zero."""
    simulation = cluster(12)
    simulation.conditions = Conditions(loss=0.3)
    simulation.run_until(simulation.now + 200)
    simulation.conditions = Conditions()
    for number in range(12):
        name = f"n{number}"
        simulation.crash(name)
        simulation.run_until(simulation.now + 1.3)
        simulation.start(name, [f"n{(number + 1) % 12}"])
    simulation.run_until_agreed(90)


def test_leaving_is_not_mistaken_for_a_crash() -> None:
    simulation = cluster(10)
    simulation.leave("n4")
    simulation.run_until_agreed(30)
    states = {change.after.state for _, change in simulation.log if change.after.name == "n4"}
    assert states == {State.ALIVE, State.LEFT}


def test_the_same_seed_gives_the_same_run() -> None:
    """Also in another process, where Python orders sets differently."""
    script = "from gossipmesh.schedules import run_schedule as r; print([r(s) for s in range(8)])"
    outcomes = {
        subprocess.run(
            [sys.executable, "-c", script],
            env=os.environ | {"PYTHONHASHSEED": number},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for number in ("1", "2", "3")
    }
    assert len(outcomes) == 1


def test_the_simulator_notices_a_missed_crash() -> None:
    """A checker that never complains would prove nothing."""
    simulation = cluster(5)
    simulation.crash("n2")
    simulation.now += simulation.bound + 1  # as if no node had done anything in all that time
    with pytest.raises(Violation, match="n0 holds"):
        simulation.run_until_agreed(0)
    with pytest.raises(Violation, match="to notice that n2 crashed"):
        simulation.check_bound()
