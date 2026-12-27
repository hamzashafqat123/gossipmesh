"""Measurements for the README. The first two run on simulated time, the third on real processes.

python benchmarks/measure.py loss        false suspicions against packet loss
python benchmarks/measure.py detection   time to notice a crash against cluster size
python benchmarks/measure.py processes   the same with real processes that are killed
"""

from __future__ import annotations

import argparse
import dataclasses
import random
import statistics
import time

from gossipmesh import Settings
from gossipmesh.demo.cluster import LocalCluster
from gossipmesh.simulator import Conditions, Simulation


def cluster(seed: int, size: int, settings: Settings, conditions: Conditions) -> Simulation:
    simulation = Simulation(seed, settings)
    for number in range(size):
        simulation.start(f"n{number}", ["n0"] if number else [])
    simulation.run_until_agreed(300)
    simulation.conditions = conditions
    return simulation


def expected_failure(loss: float, helpers: int) -> float:
    """A probe fails if ping or ack is lost, and one of four messages on every indirect path."""
    arrives = 1 - loss
    return (1 - arrives**2) * (1 - arrives**4) ** helpers


def measure_loss(size: int, seconds: float, settings: Settings) -> None:
    print(f"{size} healthy nodes, {seconds:.0f} simulated seconds, one probe per second")
    print("loss | failed probes | expected | wrongly suspected at once | wrongly declared dead")
    for percent in (0, 5, 10, 20, 30, 40, 50, 60, 70):
        loss = percent / 100
        simulation = cluster(percent, size, settings, Conditions(loss=loss))
        counters = [node.membership.counters for node in simulation.nodes.values()]
        before = [dataclasses.replace(counter) for counter in counters]
        begin, suspected, samples = simulation.now, 0, 0
        while simulation.now < begin + seconds:
            simulation.run_until(simulation.now + 1)
            views = [node.membership.members() for node in simulation.nodes.values()]
            suspected += sum(record.state > 0 for view in views for record in view)
            samples += size * (size - 1)
        probes = sum(c.probes - b.probes for c, b in zip(counters, before, strict=True))
        failed = sum(
            c.failed_probes - b.failed_probes for c, b in zip(counters, before, strict=True)
        )
        print(
            f"{percent:3}% | {failed}/{probes} = {failed / probes:.3%} "
            f"| {expected_failure(loss, settings.helpers):.3%} "
            f"| {suspected / samples:.3%} | {simulation.tally.false_deaths}",
            flush=True,
        )


def measure_detection(sizes: list[int], trials: int, settings: Settings) -> None:
    print(f"{trials} crashes per row, one probe per second, times in seconds")
    print("nodes | loss | first node, median | all nodes, median | all nodes, worst | bound")
    for size in sizes:
        for loss in (0.0, 0.1):
            first, last = [], []
            for trial in range(trials):
                simulation = cluster(trial, size, settings, Conditions(loss=loss))
                simulation.run_until(simulation.now + random.Random(trial).uniform(20, 40))
                crashed_at = simulation.now
                simulation.crash("n1")
                noticed: list[float] = []
                while len(noticed) < size - 1:
                    simulation.run_until(simulation.now + 0.1)
                    simulation.check_bound()
                    noticed = [
                        change.at
                        for _, change in simulation.log
                        if change.after.name == "n1"
                        and change.after.state.gone
                        and change.at >= crashed_at
                    ]
                first.append(min(noticed) - crashed_at)
                last.append(max(noticed) - crashed_at)
            print(
                f"{size:3} | {loss:.0%} | {statistics.median(first):.1f} "
                f"| {statistics.median(last):.1f} | {max(last):.1f} "
                f"| {settings.detection_bound(size):.0f}",
                flush=True,
            )


def measure_processes(size: int, trials: int) -> None:
    cluster = LocalCluster(size, probe_interval=1.0)
    first, last = [], []
    try:
        cluster.start()
        for trial in range(trials):
            if not cluster.wait_for(cluster.agreed, 120):
                raise SystemExit("the nodes do not agree")
            time.sleep(random.Random(trial).uniform(1, 4))
            name = cluster.names[trial % size]
            cluster.kill(name)
            incident = cluster.incidents[-1]
            cluster.wait_for(lambda now=incident: not now.open, 120)  # type: ignore[misc]
            first.append(min(incident.noticed.values()))
            last.append(max(incident.noticed.values()))
            cluster.restart(name)
    finally:
        cluster.close()
    bound = cluster.settings.detection_bound(size)
    print(f"{size} processes, {trials} kills, one probe per second, times in seconds")
    print(f"first node: median {statistics.median(first):.1f}, worst {max(first):.1f}")
    print(f"all nodes: median {statistics.median(last):.1f}, worst {max(last):.1f}")
    print(f"bound: {bound:.0f}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0] if __doc__ else "")
    parser.add_argument("what", choices=["loss", "detection", "processes"])
    parser.add_argument("--nodes", type=int, nargs="+")
    parser.add_argument("--seconds", type=float, default=600)
    parser.add_argument("--trials", type=int, default=20)
    parser.add_argument("--gossip-factor", type=int, default=Settings().gossip_factor)
    parser.add_argument("--suspicion-factor", type=int, default=Settings().suspicion_factor)
    arguments = parser.parse_args()
    settings = Settings(
        gossip_factor=arguments.gossip_factor, suspicion_factor=arguments.suspicion_factor
    )
    if arguments.what == "loss":
        measure_loss((arguments.nodes or [25])[0], arguments.seconds, settings)
    elif arguments.what == "detection":
        measure_detection(arguments.nodes or [5, 10, 25, 50], arguments.trials, settings)
    else:
        measure_processes((arguments.nodes or [7])[0], arguments.trials)


if __name__ == "__main__":
    main()
