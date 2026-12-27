"""Whole clusters on virtual time, in one thread, repeatable from a seed.

The nodes run the real `Membership` code and exchange real encoded bytes. Only the clock, the
network and the random numbers are simulated. The simulator knows the truth, so it can judge
every change of mind while it happens and stops with a `Violation` if a promise is broken.
"""

from __future__ import annotations

import heapq
import itertools
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from gossipmesh.membership import Change, Membership
from gossipmesh.rules import Address, Record, State
from gossipmesh.settings import Settings

SOCKET_BUFFER = 500  # datagrams a frozen process can have waiting


class Violation(AssertionError):
    """A guarantee was broken."""


@dataclass(slots=True)
class Conditions:
    loss: float = 0.0
    duplicate: float = 0.0
    delay: tuple[float, float] = (0.001, 0.02)
    spike: float = 0.0
    """Share of messages that take up to `spike_delay`, long enough to be overtaken."""
    spike_delay: float = 2.0
    sync_failure: float = 0.0


@dataclass(slots=True)
class SimNode:
    name: str
    address: Address
    membership: Membership
    network: _SimNetwork
    started: float
    running: bool = True
    paused_since: float | None = None
    paused_total: float = 0.0
    inbox: list[Callable[[], None]] = field(default_factory=list)
    wake_at: float | None = None
    noticed_from: dict[str, float] = field(default_factory=dict)
    """Per member: the moment from which the detection bound counts, in this node's time."""

    def own_time(self, now: float) -> float:
        """Time during which this node was not frozen."""
        frozen = now - self.paused_since if self.paused_since is not None else 0.0
        return now - self.paused_total - frozen


@dataclass(slots=True)
class Detection:
    observer: str
    subject: str
    seconds: float
    """Since the crash, or since the last newer news about the crashed node that came later."""


@dataclass(slots=True)
class Tally:
    datagrams: int = 0
    lost: int = 0
    bytes: int = 0
    largest: int = 0
    syncs: int = 0
    false_suspicions: int = 0
    """Raised about a member that was running and reachable at that moment."""
    false_deaths: int = 0
    """The same for deaths. Includes suspicions from a split or an earlier life just ended."""
    detections: list[Detection] = field(default_factory=list)


class _SimNetwork:
    def __init__(self, simulation: Simulation, name: str) -> None:
        self._simulation = simulation
        self._name = name

    def send(self, data: bytes, to: Address) -> None:
        self._simulation.datagram(self._name, data, to)

    def sync(self, data: bytes, to: Address) -> None:
        self._simulation.exchange(self._name, data, to)


class Simulation:
    def __init__(
        self,
        seed: int,
        settings: Settings | None = None,
        conditions: Conditions | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.conditions = conditions or Conditions()
        self.now = 0.0
        self.nodes: dict[str, SimNode] = {}
        self.tally = Tally()
        self.log: list[tuple[str, Change]] = []
        self._rng = random.Random(seed)
        self._by_address: dict[Address, str] = {}
        self._sides: dict[str, int] = {}
        self._events: list[tuple[float, int, Callable[[], None]]] = []
        self._order = itertools.count()
        self._issued: dict[str, int] = {}

    # Controls

    def start(self, name: str, seeds: Iterable[str] = (), address: Address | None = None) -> None:
        """Start a node, or start it again without any memory of its earlier life."""
        earlier = self.nodes.get(name)
        if earlier and earlier.running:
            raise ValueError(f"{name} is already running")
        if address is None:
            address = earlier.address if earlier else self._new_address()
        network = _SimNetwork(self, name)
        node = SimNode(
            name,
            address,
            Membership(
                name,
                address,
                network,
                rng=random.Random(self._rng.getrandbits(64)),
                now=self.now,
                settings=self.settings,
                seeds=[self.nodes[seed].address for seed in seeds],
                on_change=lambda change: self._judge(node, change),
            ),
            network,
            self.now,
        )
        self.nodes[name] = node
        self._by_address[address] = name
        self._issued[name] = max(self._issued.get(name, 0), 0)
        self._schedule_wake(node)

    def new_address(self) -> Address:
        return self._new_address()

    def _new_address(self) -> Address:
        number = len(self._by_address) + 1
        return Address(f"10.0.{number // 250}.{number % 250 + 1}", 7946)

    def crash(self, name: str) -> None:
        node = self.nodes[name]
        node.running = False
        node.inbox.clear()
        for other in self.running():
            other.noticed_from[name] = other.own_time(self.now)

    def leave(self, name: str) -> None:
        node = self.nodes[name]
        node.membership.leave(self.now)
        self._schedule_wake(node)

    def pause(self, name: str) -> None:
        node = self.nodes[name]
        if node.paused_since is None:
            node.paused_since = self.now

    def resume(self, name: str) -> None:
        node = self.nodes[name]
        if node.paused_since is None:
            return
        node.paused_total += self.now - node.paused_since
        node.paused_since = None
        waiting, node.inbox = node.inbox, []
        for deliver in waiting:
            deliver()
        self._schedule_wake(node)

    def split(self, groups: Iterable[Iterable[str]]) -> None:
        """Nodes in different groups cannot reach each other. Unnamed nodes form one group."""
        self._sides = {name: i for i, group in enumerate(groups, start=1) for name in group}

    def heal(self) -> None:
        self._sides = {}

    # Time

    def at(self, time: float, action: Callable[[], None]) -> None:
        heapq.heappush(self._events, (time, next(self._order), action))

    def run_until(self, time: float) -> None:
        while self._events and self._events[0][0] <= time:
            self.now, _, action = heapq.heappop(self._events)
            action()
        self.now = time

    def run_until_agreed(self, limit: float) -> float:
        """Run until every node is right about every other. Returns how long that took."""
        begin = self.now
        while (problem := self.disagreement()) is not None:
            if self.now - begin >= limit:
                raise Violation(f"no agreement after {limit:.0f} s: {problem}")
            self.run_until(self.now + self.settings.probe_interval / 4)
        return self.now - begin

    # Judging

    def running(self) -> list[SimNode]:
        return [node for node in self.nodes.values() if node.running]

    @property
    def bound(self) -> float:
        return self.settings.detection_bound(len(self.nodes))

    def disagreement(self) -> str | None:
        """None if all running nodes hold the same, true list of members."""
        reference: tuple[str, dict[str, Record]] | None = None
        for node in self.running():
            view = {record.name: record for record in node.membership.members()}
            for name, other in self.nodes.items():
                held = view.get(name)
                if other.running and held != other.membership.me:
                    return f"{node.name} holds {held} but the truth is {other.membership.me}"
                if not other.running and held is not None and not held.state.gone:
                    return f"{node.name} holds {held}, which is not running"
            if reference is None:
                reference = node.name, view
            elif view != reference[1]:
                different = {n for n in self.nodes if view.get(n) != reference[1].get(n)}
                return f"{node.name} and {reference[0]} differ about {sorted(different)}"
        return None

    def check_bound(self) -> None:
        """Raise if a crash is still unnoticed somewhere although the bound has passed."""
        for node in self.running():
            for record in node.membership.members():
                if not record.state.gone and not self.nodes[record.name].running:
                    self._check_delay(node, record.name)

    def _check_delay(self, node: SimNode, subject: str) -> float:
        delay = node.own_time(self.now) - node.noticed_from[subject]
        if delay > self.bound + 1e-6:
            raise Violation(
                f"{node.name} needed {delay:.2f} s to notice that {subject} crashed; "
                f"the bound for {len(self.nodes)} nodes is {self.bound:.2f} s"
            )
        return delay

    def _judge(self, node: SimNode, change: Change) -> None:
        self.log.append((node.name, change))
        after, before = change.after, change.before
        subject = self.nodes[after.name]
        self._issued[after.name] = max(self._issued[after.name], subject.membership.me.incarnation)
        if after.incarnation > self._issued[after.name]:
            raise Violation(f"{node.name} holds an incarnation nobody issued: {after}")
        if before is None or after.incarnation > before.incarnation:
            node.noticed_from[after.name] = node.own_time(self.now)
        if not subject.running:
            if after.state.gone and before is not None and not before.state.gone:
                delay = self._check_delay(node, after.name)
                self.tally.detections.append(Detection(node.name, after.name, delay))
        elif subject.paused_since is None and self._reachable(node.name, subject.name):
            if after.state is State.SUSPECT and change.cause == "probe":
                self.tally.false_suspicions += 1
            if after.state is State.DEAD and change.cause == "timeout":
                self.tally.false_deaths += 1

    # Network

    def _reachable(self, one: str, other: str) -> bool:
        return self._sides.get(one, 0) == self._sides.get(other, 0)

    def _delay(self) -> float:
        if self._rng.random() < self.conditions.spike:
            return self._rng.uniform(0, self.conditions.spike_delay)
        return self._rng.uniform(*self.conditions.delay)

    def datagram(self, sender: str, data: bytes, to: Address) -> None:
        self.tally.datagrams += 1
        self.tally.bytes += len(data)
        self.tally.largest = max(self.tally.largest, len(data))
        if len(data) > self.settings.max_datagram:
            raise Violation(f"{sender} sent a datagram of {len(data)} bytes")
        source = self.nodes[sender].address
        copies = 2 if self._rng.random() < self.conditions.duplicate else 1
        for _ in range(copies):
            if self._rng.random() < self.conditions.loss:
                self.tally.lost += 1
            else:
                self._deliver(
                    sender,
                    to,
                    lambda node: node.membership.on_datagram(data, source, self.now),
                )

    def exchange(self, sender: str, data: bytes, to: Address) -> None:
        self.tally.syncs += 1
        if self._rng.random() < self.conditions.sync_failure:
            return
        asking = self.nodes[sender]

        def answer(node: SimNode) -> None:
            reply = node.membership.on_sync(data, self.now)
            if reply is None or self._rng.random() < self.conditions.sync_failure:
                return

            def receive(back: SimNode) -> None:
                if back is asking:  # not a later life of the same name
                    back.membership.on_sync_reply(reply, self.now)

            self._deliver(node.name, asking.address, receive)

        self._deliver(sender, to, answer)

    def _deliver(self, sender: str, to: Address, action: Callable[[SimNode], None]) -> None:
        def arrive() -> None:
            name = self._by_address.get(to)
            if name is None or not self._reachable(sender, name):
                return
            node = self.nodes[name]
            if not node.running or node.address != to:
                return
            if node.paused_since is not None:
                if len(node.inbox) < SOCKET_BUFFER:
                    node.inbox.append(lambda: handle(node))
                return
            handle(node)

        def handle(node: SimNode) -> None:
            if node.running:
                action(node)
                self._schedule_wake(node)

        self.at(self.now + self._delay(), arrive)

    def _schedule_wake(self, node: SimNode) -> None:
        if not node.running:
            return
        if node.membership.has_left:
            self.crash(node.name)  # from here on it is as silent as a crashed one
            return
        time = max(self.now, node.membership.next_wakeup())
        if node.wake_at is not None and node.wake_at <= time:
            return
        node.wake_at = time

        def wake() -> None:
            if node.wake_at != time:
                return
            node.wake_at = None
            if node.running and node.paused_since is None:
                node.membership.tick(self.now)
                self._schedule_wake(node)

        self.at(time, wake)
