"""One node, with the test playing the rest of the cluster."""

from __future__ import annotations

import random
from collections import Counter

import pytest

from gossipmesh.membership import Change, Membership
from gossipmesh.rules import Address, Record, State
from gossipmesh.settings import Settings
from gossipmesh.wire import (
    Kind,
    Message,
    Update,
    decode,
    decode_frame,
    encode,
    encode_frame,
)

ALIVE, SUSPECT, DEAD, LEFT = State


def address(name: str) -> Address:
    return Address(f"10.0.0.{sum(name.encode()) % 250 + 1}", 7946)


def record(name: str, state: State = ALIVE, incarnation: int = 0) -> Record:
    return Record(name, address(name), incarnation, state)


class Stage:
    """Runs a node called `me` and records what it sends."""

    def __init__(self, *others: str, seeds: tuple[str, ...] = (), **settings: object) -> None:
        self.now = 0.0
        self.sent: list[tuple[Message, Address]] = []
        self.synced: list[tuple[list[Update], Address]] = []
        self.changes: list[Change] = []
        self.answering = set(others)
        self.settings = Settings(**settings)  # type: ignore[arg-type]
        self.node = Membership(
            "me",
            address("me"),
            self,
            rng=random.Random(5),
            now=0.0,
            settings=self.settings,
            seeds=[address(seed) for seed in seeds],
            on_change=self.changes.append,
        )
        for other in others:
            self.hear(other)

    def send(self, data: bytes, to: Address) -> None:
        assert len(data) <= self.settings.max_datagram
        self.sent.append((decode(data, self.settings.key), to))

    def sync(self, data: bytes, to: Address) -> None:
        self.synced.append((list(decode_frame(data, self.settings.key).updates), to))

    def hear(
        self,
        sender: str,
        *gossip: Record,
        kind: Kind = Kind.NACK,
        seq: int = 0,
        subject: str = "nobody",
        claims: Record | None = None,
    ) -> None:
        """A NACK that belongs to nothing is a plain carrier for gossip."""
        updates = tuple(Update(claim) for claim in gossip)
        own = Update(claims or record(sender))
        message = Message(kind, seq, subject, address(subject), own, updates)
        data = encode(message, self.settings.key)
        self.node.on_datagram(data, address(sender), self.now)

    def hear_sync(self, sender: str, *updates: Update) -> None:
        everything = (Update(record(sender)), *updates)
        self.node.on_sync(encode_frame(Kind.SYNC, everything), self.now)

    def run(self, seconds: float) -> None:
        """Let time pass. Pings to members in `answering` are answered at once."""
        end = self.now + seconds
        while self.node.next_wakeup() <= end:
            self.now = max(self.now, self.node.next_wakeup())
            before = len(self.sent)
            self.node.tick(self.now)
            for message, _ in self.sent[before:]:
                if message.kind is Kind.PING and message.subject in self.answering:
                    self.hear(
                        message.subject, kind=Kind.ACK, seq=message.seq, subject=message.subject
                    )
        self.now = end

    def state(self, name: str) -> State | None:
        held = self.node.get(name)
        return held.state if held else None

    def pings(self) -> list[str]:
        return [message.subject for message, _ in self.sent if message.kind is Kind.PING]


# Failure detector


def test_a_round_visits_everyone_once_before_repeating() -> None:
    names = [f"n{number}" for number in range(8)]
    stage = Stage(*names)
    stage.run(40)
    pings = stage.pings()
    rounds = [pings[i : i + 8] for i in range(0, 40, 8)]
    assert all(sorted(one) == names for one in rounds)
    assert len({tuple(one) for one in rounds}) > 1  # in a new order each time


def test_a_newcomer_is_probed_within_the_current_round() -> None:
    stage = Stage(*[f"n{number}" for number in range(6)])
    stage.run(8)
    stage.answering.add("new")
    stage.hear("n0", record("new"))
    stage.run(7)
    assert "new" in stage.pings()[-7:]


def test_others_are_asked_before_anyone_is_suspected() -> None:
    stage = Stage("a", "b", "c", "d", "silent")
    stage.answering.discard("silent")
    while "silent" not in stage.pings():
        stage.run(0.01)
    stage.run(0.5)
    asked = [(m.subject, to) for m, to in stage.sent if m.kind is Kind.PING_REQ]
    assert len(asked) == len(set(asked)) == 3
    assert {subject for subject, _ in asked} == {"silent"}
    assert address("silent") not in {to for _, to in asked}
    assert stage.state("silent") is ALIVE
    stage.run(0.6)
    assert stage.state("silent") is SUSPECT


def test_an_answer_through_a_helper_is_enough() -> None:
    stage = Stage("a", "b", "silent")
    stage.answering.discard("silent")
    for _ in range(30):
        before = len(stage.sent)
        stage.run(0.35)
        for message, _ in stage.sent[before:]:
            if message.kind is Kind.PING_REQ:
                stage.hear("a", kind=Kind.ACK, seq=message.seq, subject="silent")
    assert "silent" in stage.pings()
    assert stage.state("silent") is ALIVE


def test_an_answer_for_someone_else_does_not_count() -> None:
    stage = Stage("silent")
    stage.answering.clear()
    stage.run(1)
    ping = stage.sent[-1][0]
    stage.hear("a", kind=Kind.ACK, seq=ping.seq, subject="a")
    stage.hear("silent", kind=Kind.ACK, seq=ping.seq + 1, subject="silent")
    stage.run(2)
    assert stage.state("silent") is SUSPECT


def test_a_suspect_dies_only_after_its_time_to_object() -> None:
    stage = Stage("a", "b")
    stage.hear("a", record("b", SUSPECT))
    patience = stage.settings.suspicion_timeout(3)
    stage.answering.discard("b")
    stage.run(patience - 0.1)
    assert stage.state("b") is SUSPECT
    stage.run(0.2)
    assert stage.state("b") is DEAD
    assert stage.changes[-1].cause == "timeout"


def test_repeated_suspicion_does_not_extend_the_time() -> None:
    stage = Stage("a", "b")
    stage.hear("a", record("b", SUSPECT))
    for _ in range(int(stage.settings.suspicion_timeout(3)) + 1):
        stage.run(1)
        stage.hear("a", record("b", SUSPECT))
    assert stage.state("b") is DEAD


def test_a_node_answers_only_to_its_own_name() -> None:
    stage = Stage("a")
    stage.hear("a", kind=Kind.PING, seq=7, subject="earlier-owner")
    assert stage.sent == []
    stage.hear("a", kind=Kind.PING, seq=7, subject="me")
    message, to = stage.sent[-1]
    assert (message.kind, message.seq, message.subject, to) == (Kind.ACK, 7, "me", address("a"))


def test_a_helper_passes_the_answer_on() -> None:
    stage = Stage("asks", "target")
    stage.hear("asks", kind=Kind.PING_REQ, seq=9, subject="target")
    ping, to = stage.sent[-1]
    assert (ping.kind, ping.subject, to) == (Kind.PING, "target", address("target"))
    stage.hear("target", kind=Kind.ACK, seq=ping.seq, subject="target")
    message, to = stage.sent[-1]
    assert (message.kind, message.seq, message.subject) == (Kind.ACK, 9, "target")
    assert to == address("asks")


def test_a_helper_reports_that_nobody_answered() -> None:
    stage = Stage("asks", "target")
    stage.answering.clear()
    stage.hear("asks", kind=Kind.PING_REQ, seq=9, subject="target")
    stage.run(0.69)
    nacks = [(m.seq, to) for m, to in stage.sent if m.kind is Kind.NACK]
    assert nacks == [(9, address("asks"))]


def test_doubt_grows_only_when_helpers_are_silent_too() -> None:
    stage = Stage("a", "b", "c", "silent")
    stage.answering.clear()
    stage.run(1.5)
    assert stage.node.doubt == 1

    stage = Stage("a", "b", "c", "silent")
    stage.answering.discard("silent")
    for _ in range(40):
        before = len(stage.sent)
        stage.run(0.1)
        for message, _ in stage.sent[before:]:
            if message.kind is Kind.PING_REQ:
                for helper in "abc":
                    stage.hear(helper, kind=Kind.NACK, seq=message.seq, subject="silent")
    assert stage.node.counters.failed_probes >= 1
    assert stage.node.doubt == 0


def test_time_spent_frozen_is_not_held_against_others() -> None:
    stage = Stage("a", "b")
    stage.hear("a", record("b", SUSPECT))
    stage.run(1)
    stage.now += 1000  # nothing ran, although many deadlines passed
    stage.node.tick(stage.now)
    assert stage.state("b") is SUSPECT
    assert stage.node.counters.stalls == 1
    stage.hear("b", claims=record("b", ALIVE, 1))  # was waiting in the socket all along
    assert stage.state("b") is ALIVE


# Standing up for itself


@pytest.mark.parametrize("state", [SUSPECT, DEAD, LEFT])
def test_a_live_node_overrules_what_is_said_about_it(state: State) -> None:
    stage = Stage("a")
    stage.hear("a", record("me", state, 4))
    assert stage.node.me == record("me", ALIVE, 5)
    stage.run(1)
    assert stage.sent[-1][0].sender.record == record("me", ALIVE, 5)
    stage.hear("a", record("me", state, 4))
    assert stage.node.me.incarnation == 5


def test_an_accused_member_hears_of_it_in_the_next_message() -> None:
    stage = Stage("a", "b")
    stage.hear("a", record("b", DEAD))
    stage.sent.clear()
    for _ in range(50):  # long after ordinary gossip about it has stopped
        stage.hear("b", kind=Kind.PING, seq=1, subject="me")
        assert record("b", DEAD) in [update.record for update in stage.sent[-1][0].gossip]


def test_a_dead_member_that_refutes_is_back() -> None:
    stage = Stage("a", "b")
    stage.hear("a", record("b", DEAD))
    stage.hear("b")
    assert stage.state("b") is DEAD
    stage.hear("b", claims=record("b", ALIVE, 1))
    assert stage.state("b") is ALIVE


# Gossip


def test_news_is_passed_on_about_log_n_times() -> None:
    others = [f"n{number}" for number in range(15)]
    stage = Stage(*others)
    stage.run(60)
    stage.sent.clear()
    stage.hear("n0", record("n1", LEFT))
    stage.run(60)
    told = Counter(update.record for message, _ in stage.sent for update in message.gossip)
    # 15 members are left, this node included.
    assert told == {record("n1", LEFT): 3 * 4}


def test_a_flood_of_news_still_fits_into_datagrams() -> None:
    stage = Stage("a", max_datagram=512, key=b"0123456789abcdef")
    for start in range(0, 300, 10):
        stage.hear("a", *[record(f"member-{n}") for n in range(start, start + 10)])
    assert stage.node.size == 302
    stage.run(30)  # `send` checks the size of every one
    assert stage.sent


def test_suspicion_about_a_stranger_is_kept_and_followed_up() -> None:
    stage = Stage("a")
    stage.hear("a", record("stranger", SUSPECT, 3))
    assert stage.state("stranger") is SUSPECT
    stage.run(20)
    assert stage.state("stranger") is DEAD


# Full state exchange


def test_joining_asks_seeds_until_one_answers() -> None:
    stage = Stage(seeds=("a", "b"))
    stage.run(5)
    assert {to for _, to in stage.synced} == {address("a"), address("b")}
    stage.node.on_sync_reply(
        encode_frame(Kind.SYNC_REPLY, [Update(record("a")), Update(record("c"))]), stage.now
    )
    assert [member.name for member in stage.node.members()] == ["a", "c", "me"]


def test_lost_members_are_asked_from_time_to_time() -> None:
    stage = Stage("a", "gone")
    stage.answering.discard("gone")
    stage.hear("a", record("gone", DEAD))
    stage.run(40)
    assert address("gone") in {to for _, to in stage.synced}


def test_deaths_learned_in_an_exchange_are_only_suspicions() -> None:
    stage = Stage("a", "b")
    stage.hear_sync("c", Update(record("b", DEAD)), Update(record("x", DEAD), 5.0))
    assert stage.state("b") is SUSPECT
    assert stage.state("x") is DEAD  # no reason to doubt: this node has never seen it alive


def test_gone_members_are_forgotten_everywhere_at_about_the_same_time() -> None:
    stage = Stage("a", forget_after=100.0)
    stage.hear_sync("a", Update(record("old", DEAD), 95.0), Update(record("older", LEFT), 101.0))
    assert stage.state("old") is DEAD
    assert stage.state("older") is None
    stage.run(7)
    assert stage.state("old") is None


# A second life


def test_a_restarted_node_overrules_its_former_self() -> None:
    stage = Stage()
    stage.hear_sync("a", Update(record("me", DEAD, 41)))
    assert stage.node.me == record("me", ALIVE, 42)


def test_a_restart_at_a_new_address_replaces_the_old_one() -> None:
    stage = Stage("a", "b")
    moved = Record("b", Address("10.9.9.9", 1), 1, ALIVE)
    stage.hear("b", claims=moved)
    assert stage.node.get("b") == moved


# Leaving


def test_leaving_is_announced_until_confirmed() -> None:
    stage = Stage("a", "b", "c", "d", "e")
    stage.node.leave(stage.now)
    assert not stage.node.has_left
    assert all(message.sender.record.state is LEFT for message, _ in stage.sent)
    stage.run(1)
    assert stage.node.has_left
    assert len(set(stage.pings())) >= 3


def test_leaving_does_not_wait_forever() -> None:
    stage = Stage("a", "b")
    stage.answering.clear()
    stage.node.leave(stage.now)
    stage.run(3)
    assert stage.node.has_left
    alone = Stage()
    alone.node.leave(0.0)
    assert alone.node.has_left


def test_a_leaving_node_does_not_take_it_back() -> None:
    stage = Stage("a")
    stage.node.leave(stage.now)
    stage.hear("a", record("me", DEAD))
    assert stage.node.me.state is LEFT


# Bad input


def test_malformed_input_is_counted_and_changes_nothing() -> None:
    stage = Stage("a")
    before = stage.node.members()
    rng = random.Random(3)
    for size in range(200):
        stage.node.on_datagram(rng.randbytes(size), address("a"), stage.now)
        stage.node.on_sync_reply(rng.randbytes(size), stage.now)
        assert stage.node.on_sync(rng.randbytes(size), stage.now) is None
    assert stage.node.counters.rejected == 600
    assert stage.node.members() == before


def test_a_query_reads_the_list_without_joining() -> None:
    stage = Stage("a")
    reply = stage.node.on_sync(encode_frame(Kind.QUERY, ()), stage.now)
    assert reply is not None
    assert [u.record.name for u in decode_frame(reply).updates] == ["me", "a"]
    assert stage.node.size == 2


@pytest.mark.parametrize(
    "wrong",
    [
        {"probe_timeout": 1.0},
        {"suspicion_factor": 0},
        {"max_datagram": 100},
        {"key": b"short"},
        {"helpers": -1},
        {"sync_interval": 0},
        {"forget_after": 1.0},
    ],
)
def test_settings_that_cannot_work_are_refused(wrong: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        Settings(**wrong)  # type: ignore[arg-type]


def test_a_second_node_with_the_same_name_is_counted() -> None:
    stage = Stage("a")
    rival = Address("10.9.9.9", 1)
    stage.hear("a", Record("me", rival, 3, ALIVE))  # could be a former life
    assert stage.node.counters.name_conflicts == 0
    stage.hear("a", Record("me", rival, 5, ALIVE))  # a former life would not go on
    assert stage.node.counters.name_conflicts == 1
