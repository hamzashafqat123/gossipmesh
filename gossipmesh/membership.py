"""The membership protocol of one node, without any I/O.

Time, randomness and the network are passed in, so the real node and the simulator run exactly
this code. The caller has two duties: hand over every datagram and frame that arrives, and call
`tick` at the time `next_wakeup` names.

Reading order: `tick` drives everything. `_start_probe`, `_ask_helpers` and `_finish_probe` are
the failure detector. `_learn` decides what to believe, using the rules in `rules.py`.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from typing import Protocol

from gossipmesh.gossip import GossipQueue
from gossipmesh.rules import Address, Record, State, must_refute, wins
from gossipmesh.settings import Settings
from gossipmesh.wire import (
    TAG_SIZE,
    Frame,
    Kind,
    Message,
    Update,
    WireError,
    check_name,
    decode,
    decode_frame,
    encode_body,
    encode_frame,
    encode_update,
    seal,
)

MAX_RELAYS = 1000
NACK_AT = 0.8  # share of the time left in a probe after which a helper reports "no answer"
LEAVE_ACKS = 3


class Network(Protocol):
    """What the protocol needs from the outside. Neither call may block or raise."""

    def send(self, data: bytes, to: Address) -> None:
        """Send one datagram. It may be lost."""

    def sync(self, data: bytes, to: Address) -> None:
        """Start an exchange with this member. A reply is handed to `on_sync_reply`."""


@dataclass(frozen=True, slots=True)
class Change:
    """A node changed its mind about a member."""

    at: float
    before: Record | None
    after: Record
    cause: str
    """probe, timeout, gossip or sync."""


@dataclass(slots=True)
class Counters:
    probes: int = 0
    failed_probes: int = 0
    refutations: int = 0
    rejected: int = 0
    stalls: int = 0
    name_conflicts: int = 0


@dataclass(slots=True)
class _Member:
    record: Record
    since: float


@dataclass(slots=True)
class _Probe:
    target: Record
    seq: int
    ask_at: float
    end: float
    answered: bool = False
    asked: set[str] = field(default_factory=set)
    heard_helper: bool = False


@dataclass(slots=True)
class _Relay:
    """A probe made on behalf of another node."""

    requester: Address
    requester_name: str
    seq: int
    subject: Record
    nack_at: float
    end: float


class Membership:
    def __init__(
        self,
        name: str,
        address: Address,
        network: Network,
        *,
        rng: random.Random,
        now: float,
        settings: Settings | None = None,
        seeds: Iterable[Address] = (),
        on_change: Callable[[Change], None] | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.counters = Counters()
        self._me = Record(check_name(name), address, 0, State.ALIVE)
        self._network = network
        self._rng = rng
        self._seeds = [seed for seed in dict.fromkeys(seeds) if seed != address]
        self._on_change = on_change
        self._members: dict[str, _Member] = {}
        self._present = 0  # how many of them are alive or suspect
        self._suspects: dict[str, tuple[float, float]] = {}  # name -> (since, patience)
        self._gossip = GossipQueue()
        self._round: list[str] = []  # who is still to be probed in this round, last one first
        self._probe: _Probe | None = None
        self._relays: dict[int, _Relay] = {}
        self._seq = rng.getrandbits(32)
        self._doubt = 0
        self._next_probe = now + rng.uniform(0, self.settings.probe_interval)
        self._next_sync = now
        self._leaving_until: float | None = None
        self._goodbyes: dict[int, str] = {}  # sequence number -> name of the member told
        self._goodbye_acks: set[str] = set()

    # What the application sees

    @property
    def me(self) -> Record:
        return self._me

    def members(self) -> list[Record]:
        """Everyone this node knows of, itself included, by name."""
        records = [self._me, *(member.record for member in self._members.values())]
        return sorted(records, key=lambda record: record.name)

    def get(self, name: str) -> Record | None:
        if name == self._me.name:
            return self._me
        member = self._members.get(name)
        return member.record if member else None

    @property
    def size(self) -> int:
        """Members that are not gone, this node included."""
        return 1 + self._present

    @property
    def doubt(self) -> int:
        """Above 0 when this node has reason to think the fault is on its own side."""
        return self._doubt

    @property
    def probing(self) -> str | None:
        return self._probe.target.name if self._probe else None

    # Time

    def next_wakeup(self) -> float:
        if self._me.state is State.LEFT:
            return self._next_probe if self._leaving_until is not None else math.inf
        times = [self._next_probe, self._next_sync]
        if self._probe and not self._probe.answered and not self._probe.asked:
            times.append(self._probe.ask_at)
        if self._relays:
            times.append(min(min(relay.nack_at, relay.end) for relay in self._relays.values()))
        if self._suspects:
            times.append(min(at + self._patience(base) for at, base in self._suspects.values()))
        return min(times)

    def tick(self, now: float) -> None:
        self._notice_stall(now)
        if self._me.state is State.LEFT:
            if self._leaving_until is not None and now >= self._next_probe:
                self._say_goodbye(now)
            return
        self._end_relays(now)
        self._ask_helpers(now)
        if now >= self._next_probe:
            self._next_probe = now + self.settings.probe_interval
            self._finish_probe(now)
            self._forget(now)
            self._start_probe(now)
        self._bury(now)
        if now >= self._next_sync:
            self._start_syncs(now)

    def _notice_stall(self, now: float) -> None:
        """Do not blame others for time this node slept through.

        If the process was frozen, answers may be waiting unread and every deadline has passed
        at once. All deadlines are moved by the time that was lost.
        """
        late = now - self.next_wakeup()
        if late <= self.settings.probe_timeout:
            return
        self.counters.stalls += 1
        self._doubt = min(self.settings.max_doubt, self._doubt + 1)
        self._next_probe += late
        self._next_sync += late
        if self._leaving_until is not None:
            self._leaving_until += late
        if self._probe:
            self._probe.ask_at += late
            self._probe.end += late
        self._relays.clear()
        for name, (since, base) in self._suspects.items():
            self._suspects[name] = (since + late, base)

    # Failure detector

    def _start_probe(self, now: float) -> None:
        target = self._next_target()
        if target is None:
            return
        self._probe = _Probe(
            target,
            self._next_seq(),
            ask_at=now + self.settings.probe_timeout,
            end=now + self.settings.probe_interval,
        )
        self.counters.probes += 1
        self._send(Kind.PING, self._probe.seq, target, target.address, target.name, now)

    def _next_target(self) -> Record | None:
        """Everyone once, in random order, before anyone a second time."""
        for _ in range(2):
            while self._round:
                member = self._members.get(self._round.pop())
                if member and not member.record.state.gone:
                    return member.record
            self._round = [n for n, m in self._members.items() if not m.record.state.gone]
            self._rng.shuffle(self._round)
        return None

    def _ask_helpers(self, now: float) -> None:
        probe = self._probe
        if probe is None or probe.answered or probe.asked or now < probe.ask_at:
            return
        probe.ask_at = math.inf
        others = [
            member.record
            for member in self._members.values()
            if member.record.state is State.ALIVE and member.record.name != probe.target.name
        ]
        for helper in self._rng.sample(others, min(self.settings.helpers, len(others))):
            probe.asked.add(helper.name)
            self._send(Kind.PING_REQ, probe.seq, probe.target, helper.address, helper.name, now)

    def _finish_probe(self, now: float) -> None:
        probe, self._probe = self._probe, None
        if probe is None:
            return
        if probe.answered:
            self._doubt = max(0, self._doubt - 1)
            return
        self.counters.failed_probes += 1
        if probe.asked and not probe.heard_helper:
            # Not one helper answered either. The fault may well be on this side.
            self._doubt = min(self.settings.max_doubt, self._doubt + 1)
        # Suspect the incarnation that was probed. If newer news came in meanwhile, it wins.
        self._learn(Update(replace(probe.target, state=State.SUSPECT)), now, "probe")

    def _patience(self, base: float) -> float:
        return base * (1 + self._doubt)

    def _bury(self, now: float) -> None:
        for name, (since, base) in list(self._suspects.items()):
            if now >= since + self._patience(base):
                suspect = self._members[name].record
                self._learn(Update(replace(suspect, state=State.DEAD)), now, "timeout")

    def _forget(self, now: float) -> None:
        for name, member in list(self._members.items()):
            if member.record.state.gone and now - member.since >= self.settings.forget_after:
                del self._members[name]
                self._gossip.discard(name)

    # What to believe

    def _learn(self, update: Update, now: float, cause: str) -> None:
        claim = update.record
        if claim.name == self._me.name:
            self._defend(claim)
            return
        member = self._members.get(claim.name)
        held = member.record if member else None
        if cause == "sync" and claim.state is State.DEAD and held and not held.state.gone:
            # After a split each side brings a list of the other's "dead". Give the members on
            # it the usual time to object, instead of burying half the cluster at once.
            claim = replace(claim, state=State.SUSPECT)
        if not wins(claim, held):
            return
        if held is None and claim.state.gone and update.age >= self.settings.forget_after:
            return
        was_present = held is not None and not held.state.gone
        self._present += (not claim.state.gone) - was_present
        self._members[claim.name] = _Member(claim, now - update.age)
        self._gossip.add(claim)
        self._suspects.pop(claim.name, None)
        if claim.state is State.SUSPECT:
            patience = self.settings.suspicion_timeout(self.size)
            self._suspects[claim.name] = (now, patience)
        if not was_present and not claim.state.gone:
            self._add_to_round(claim.name)
        if self._on_change:
            self._on_change(Change(now, held, claim, cause))

    def _add_to_round(self, name: str) -> None:
        if name not in self._round:
            self._round.insert(self._rng.randint(0, len(self._round)), name)

    def _defend(self, claim: Record) -> None:
        """Overrule a claim about this node. Every message carries the new record from here on."""
        if self._me.state is State.LEFT or not must_refute(claim, self._me):
            return
        if claim.state is State.ALIVE and self.counters.refutations:
            self.counters.name_conflicts += 1
        self.counters.refutations += 1
        self._me = replace(self._me, incarnation=claim.incarnation + 1)

    # Datagrams

    def on_datagram(self, data: bytes, source: Address, now: float) -> None:
        self._notice_stall(now)
        try:
            message = decode(data, self.settings.key, self.settings.max_datagram)
        except WireError:
            self.counters.rejected += 1
            return
        for update in (message.sender, *message.gossip):
            self._learn(update, now, "gossip")
        sender = message.sender.record.name
        match message.kind:
            case Kind.PING if message.subject == self._me.name:
                self._send(Kind.ACK, message.seq, self._me, source, sender, now)
            case Kind.PING_REQ if message.subject == self._me.name:
                self._send(Kind.ACK, message.seq, self._me, source, sender, now)
            case Kind.PING_REQ:
                self._relay(message, source, now)
            case Kind.ACK:
                self._on_ack(message, now)
            case Kind.NACK:
                probe = self._probe
                if probe and probe.seq == message.seq and sender in probe.asked:
                    probe.heard_helper = True

    def _on_ack(self, message: Message, now: float) -> None:
        sender = message.sender.record.name
        probe = self._probe
        if probe and probe.seq == message.seq and probe.target.name == message.subject:
            probe.answered = True
        relay = self._relays.get(message.seq)
        if relay and relay.subject.name == message.subject == sender:
            del self._relays[message.seq]
            to, name = relay.requester, relay.requester_name
            self._send(Kind.ACK, relay.seq, relay.subject, to, name, now)
        if self._goodbyes.get(message.seq) == sender:
            self._goodbye_acks.add(sender)

    def _relay(self, message: Message, source: Address, now: float) -> None:
        if self._me.state is State.LEFT or len(self._relays) >= MAX_RELAYS:
            return
        time_left = self.settings.probe_interval - self.settings.probe_timeout
        subject = Record(message.subject, message.subject_address, 0, State.ALIVE)
        seq = self._next_seq()
        self._relays[seq] = _Relay(
            source,
            message.sender.record.name,
            message.seq,
            subject,
            nack_at=now + NACK_AT * time_left,
            end=now + time_left,
        )
        self._send(Kind.PING, seq, subject, subject.address, subject.name, now)

    def _end_relays(self, now: float) -> None:
        for seq, relay in list(self._relays.items()):
            if now >= relay.end:
                del self._relays[seq]
            elif now >= relay.nack_at:
                relay.nack_at = math.inf
                to, name = relay.requester, relay.requester_name
                self._send(Kind.NACK, relay.seq, relay.subject, to, name, now)

    def _send(
        self, kind: Kind, seq: int, subject: Record, to: Address, to_name: str, now: float
    ) -> None:
        """Send a message with as much gossip as fits into one datagram."""
        message = Message(kind, seq, subject.name, subject.address, Update(self._me))
        receiver = self._members.get(to_name)
        if receiver and receiver.record.state is not State.ALIVE:
            # Tell the accused first, whatever the queue holds. Only it can clear its name.
            accusation = Update(receiver.record, self._age(to_name, now))
            message = replace(message, gossip=(accusation,))
        body = encode_body(message)
        overhead = TAG_SIZE if self.settings.key else 0
        gossip = self._gossip.take(
            self.settings.max_datagram - overhead - len(body),
            self.settings.sends_per_update(self.size),
            lambda name: self._age(name, now),
            skip=to_name,
        )
        body += b"".join(map(encode_update, gossip))
        self._network.send(seal(body, self.settings.key), to)

    def _age(self, name: str, now: float) -> float:
        member = self._members.get(name)
        return now - member.since if member else 0.0

    def _next_seq(self) -> int:
        self._seq = (self._seq + 1) % 2**32
        return self._seq

    # Full state exchange

    def _start_syncs(self, now: float) -> None:
        """Exchange everything with one live member, and try to reach one lost one.

        The second part is what joins a new node to its seeds and brings two halves of a split
        cluster back together.
        """
        live = [m.record for m in self._members.values() if not m.record.state.gone]
        lost = [m.record.address for m in self._members.values() if m.record.state is State.DEAD]
        known = {record.address for record in live}
        lost += [seed for seed in self._seeds if seed not in known and seed not in lost]
        interval = self.settings.sync_interval if live else self.settings.probe_interval
        self._next_sync = now + interval * self._rng.uniform(0.75, 1.25)
        partners = [self._rng.choice(live).address] if live else []
        if lost:
            partners.append(self._rng.choice(lost))
        for address in partners:
            self._network.sync(self._everything(Kind.SYNC, now), address)

    def _everything(self, kind: Kind, now: float) -> bytes:
        updates = [Update(self._me)]
        updates += (Update(m.record, now - m.since) for m in self._members.values())
        return encode_frame(kind, updates, self.settings.key)

    def on_sync(self, data: bytes, now: float) -> bytes | None:
        """Handle a request and return the reply, or None if the request is not valid."""
        frame = self._read_frame(data, now)
        if frame is None or frame.kind is Kind.SYNC_REPLY:
            return None
        if frame.kind is Kind.SYNC:
            self._learn_all(frame, now)
        return self._everything(Kind.SYNC_REPLY, now)

    def on_sync_reply(self, data: bytes, now: float) -> None:
        frame = self._read_frame(data, now)
        if frame and frame.kind is Kind.SYNC_REPLY:
            self._learn_all(frame, now)

    def _read_frame(self, data: bytes, now: float) -> Frame | None:
        self._notice_stall(now)
        try:
            return decode_frame(data, self.settings.key)
        except WireError:
            self.counters.rejected += 1
            return None

    def _learn_all(self, frame: Frame, now: float) -> None:
        if self._me.state is State.LEFT:
            return
        for update in frame.updates:
            self._learn(update, now, "sync")

    # Leaving

    def leave(self, now: float) -> None:
        """Say goodbye. Keep calling `tick` until `has_left` is true."""
        if self._me.state is State.LEFT:
            return
        self._me = replace(self._me, state=State.LEFT)
        self._probe = None
        self._relays.clear()
        self._suspects.clear()
        self._leaving_until = now + 2 * self.settings.probe_interval
        self._next_probe = now
        self.tick(now)

    @property
    def has_left(self) -> bool:
        return self._me.state is State.LEFT and self._leaving_until is None

    def _say_goodbye(self, now: float) -> None:
        """Tell a few members until enough of them have confirmed. They spread the news."""
        assert self._leaving_until is not None
        untold = [
            member.record
            for name, member in self._members.items()
            if member.record.state is State.ALIVE and name not in self._goodbye_acks
        ]
        enough = len(self._goodbye_acks) >= LEAVE_ACKS or not untold
        if enough or now >= self._leaving_until:
            self._leaving_until = None
            return
        self._next_probe = now + self.settings.probe_timeout
        for target in self._rng.sample(untold, min(LEAVE_ACKS, len(untold))):
            seq = self._next_seq()
            self._goodbyes[seq] = target.name
            self._send(Kind.PING, seq, target, target.address, target.name, now)
