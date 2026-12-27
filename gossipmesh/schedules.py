"""Random schedules: a cluster lives through random faults, then has to agree again."""

from __future__ import annotations

import random
from dataclasses import dataclass

from gossipmesh.settings import Settings
from gossipmesh.simulator import Conditions, Simulation, Violation


@dataclass(frozen=True, slots=True)
class Outcome:
    seed: int
    nodes: int
    faults: tuple[str, ...]
    detections: int
    slowest_detection: float
    """As a share of the bound."""
    false_suspicions: int
    false_deaths: int
    settled_after: float


def run_schedule(seed: int, nodes: int | None = None) -> Outcome:
    """Raises `Violation` if a guarantee does not hold. The same seed gives the same run."""
    try:
        return _run(seed, nodes)
    except Violation as violation:
        size = f" --nodes {nodes}" if nodes else ""
        raise Violation(
            f"{violation}\nrepeat with: gossipmesh simulate --start {seed} --seeds 1{size}"
        ) from violation


def _run(seed: int, nodes: int | None) -> Outcome:
    rng = random.Random(f"schedule {seed}")
    size = nodes or rng.choice([2, 3, 3, 4, 5, 5, 7, 9, 12, 16])
    settings = Settings(
        sync_interval=rng.choice([5.0, 10.0, 20.0]),
        max_datagram=rng.choice([512, 1200]),
    )
    simulation = Simulation(
        rng.getrandbits(64),
        settings,
        Conditions(
            loss=rng.choice([0, 0.02, 0.1, 0.3]),
            duplicate=rng.choice([0, 0.1, 0.5]),
            delay=rng.choice([(0.001, 0.01), (0.01, 0.1), (0.05, 0.3)]),
            spike=rng.choice([0, 0.01, 0.1]),
            spike_delay=rng.choice([1.0, 5.0]),
            sync_failure=rng.choice([0, 0.1, 0.5]),
        ),
    )
    faults = _Faults(simulation, rng)
    for _ in range(size):
        simulation.at(rng.uniform(0, 8), faults.join)
    simulation.run_until(rng.uniform(8, 40))

    large = size > 20  # these cost much more time to simulate, so they get shorter lives
    for _ in range(rng.randint(3, 6 if large else 10)):
        faults.random_fault()
        simulation.run_until(simulation.now + rng.choice([0.2, 3, 15, 15 if large else 60]))
        simulation.check_bound()

    # From here on the network is stable.
    simulation.conditions = Conditions()
    faults.end_all()
    limit = 2 * simulation.bound + 20 * settings.sync_interval
    settled_after = simulation.run_until_agreed(limit)
    simulation.check_bound()

    tally = simulation.tally
    slowest = max((d.seconds for d in tally.detections), default=0.0)
    return Outcome(
        seed,
        len(simulation.nodes),
        tuple(faults.done),
        len(tally.detections),
        slowest / simulation.bound,
        tally.false_suspicions,
        tally.false_deaths,
        settled_after,
    )


class _Faults:
    """Node n0 is every node's seed. It may crash, but it always comes back."""

    def __init__(self, simulation: Simulation, rng: random.Random) -> None:
        self.simulation = simulation
        self.rng = rng
        self.done: list[str] = []
        self.joined = 0

    def join(self) -> None:
        name = f"n{self.joined}"
        self.joined += 1
        seeds = {"n0", *self.rng.sample(sorted(self.simulation.nodes), min(1, self.joined - 1))}
        self.simulation.start(name, sorted(seeds & self.simulation.nodes.keys()))

    def random_fault(self) -> None:
        kinds = ["crash", "crash", "restart", "restart", "pause", "leave", "split", "join"]
        kind = self.rng.choice(kinds)
        getattr(self, f"_{kind}")()

    def end_all(self) -> None:
        self.simulation.heal()
        for name, node in self.simulation.nodes.items():
            if node.running:
                self.simulation.resume(name)
        if not self.simulation.nodes["n0"].running:
            self._start_again("n0")

    def _pick(self) -> str | None:
        """A running node, as long as another one stays."""
        names = [node.name for node in self.simulation.running() if node.paused_since is None]
        return self.rng.choice(names) if len(names) > 1 else None

    def _crash(self) -> None:
        if name := self._pick():
            self.done.append(f"crash {name}")
            self.simulation.crash(name)

    def _restart(self) -> None:
        """Crash and come back, sooner or later than the others can notice."""
        if name := self._pick():
            self.done.append(f"restart {name}")
            self.simulation.crash(name)
            back = self.simulation.now + self.rng.choice([0.05, 2, 30, 90])
            self.simulation.at(back, lambda: self._start_again(name))

    def _start_again(self, name: str) -> None:
        if self.simulation.nodes[name].running:
            return
        moves = name != "n0" and self.rng.random() < 0.5
        address = self.simulation.new_address() if moves else None
        others = [other for other in sorted(self.simulation.nodes) if other != name]
        seeds = {"n0", self.rng.choice(others)} - {name}
        self.simulation.start(name, sorted(seeds), address)  # the order of a set is random

    def _pause(self) -> None:
        if name := self._pick():
            self.done.append(f"pause {name}")
            self.simulation.pause(name)
            back = self.simulation.now + self.rng.choice([0.5, 5, 20, 60])
            self.simulation.at(back, lambda: self.simulation.resume(name))

    def _leave(self) -> None:
        name = self._pick()
        if name and name != "n0":
            self.done.append(f"leave {name}")
            self.simulation.leave(name)

    def _split(self) -> None:
        names = sorted(self.simulation.nodes)
        self.rng.shuffle(names)
        side = names[: self.rng.randint(1, max(1, len(names) // 2))]
        self.done.append(f"split off {len(side)}")
        self.simulation.split([side])
        self.simulation.at(self.simulation.now + self.rng.choice([3, 30, 90]), self.simulation.heal)

    def _join(self) -> None:
        self.done.append(f"join n{self.joined}")
        self.join()
