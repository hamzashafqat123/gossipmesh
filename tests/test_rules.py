from __future__ import annotations

import itertools
import random

import pytest

from gossipmesh.rules import Address, Record, State, must_refute, wins

HERE = Address("10.0.0.1", 7946)
THERE = Address("10.0.0.2", 7946)


def record(incarnation: int, state: State, address: Address = HERE) -> Record:
    return Record("a", address, incarnation, state)


EVERY = [
    record(incarnation, state, address)
    for incarnation in range(3)
    for state in State
    for address in (HERE, THERE, Address("::1", 7946), Address("10.0.0.1", 7947))
]


@pytest.mark.parametrize(
    ("new", "held"),
    [
        (record(0, State.SUSPECT), record(0, State.ALIVE)),
        (record(0, State.DEAD), record(0, State.SUSPECT)),
        (record(0, State.LEFT), record(0, State.DEAD)),
        (record(1, State.ALIVE), record(0, State.SUSPECT)),
        (record(1, State.ALIVE), record(0, State.DEAD)),
        (record(1, State.ALIVE), record(0, State.LEFT)),
        (record(1, State.ALIVE, HERE), record(0, State.ALIVE, THERE)),
        (record(0, State.ALIVE, THERE), record(0, State.ALIVE, HERE)),
    ],
)
def test_the_written_rules(new: Record, held: Record) -> None:
    assert wins(new, held)
    assert not wins(held, new)


def test_anything_wins_over_nothing_and_nothing_wins_over_itself() -> None:
    for one in EVERY:
        assert wins(one, None)
        assert not wins(one, one)


def test_exactly_one_of_two_different_records_wins() -> None:
    for one, other in itertools.combinations(EVERY, 2):
        assert wins(one, other) != wins(other, one)
        assert wins(one, other) == (one.precedence > other.precedence)


def test_order_and_repetition_of_claims_do_not_matter() -> None:
    rng = random.Random(1)
    for _ in range(300):
        claims = rng.choices(EVERY, k=6)
        results = set()
        for _ in range(5):
            held = None
            for claim in rng.sample(claims * 2, 12):
                if wins(claim, held):
                    held = claim
            results.add(held)
        assert len(results) == 1


def test_what_a_live_member_has_to_refute() -> None:
    own = record(3, State.ALIVE)
    assert must_refute(record(3, State.SUSPECT), own)
    assert must_refute(record(7, State.DEAD), own)
    assert must_refute(record(7, State.ALIVE), own)  # an earlier life got that far
    assert must_refute(record(3, State.ALIVE, THERE), own)  # an earlier life was elsewhere
    assert not must_refute(own, own)
    assert not must_refute(record(2, State.DEAD), own)  # old news


def test_addresses() -> None:
    assert Address.parse("127.0.0.1:80") == Address("127.0.0.1", 80)
    assert Address.parse("[::1]:80") == Address("::1", 80)
    assert str(Address("::1", 80)) == "[::1]:80"
    for text in ("", "host", "host:", ":80", "host:x", "host:70000", "host:-1"):
        with pytest.raises(ValueError):
            Address.parse(text)
