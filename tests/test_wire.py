from __future__ import annotations

import random
from dataclasses import replace

import pytest

from gossipmesh.gossip import GossipQueue
from gossipmesh.rules import Address, Record, State
from gossipmesh.wire import (
    MAX_INCARNATION,
    TAG_SIZE,
    Kind,
    Message,
    Update,
    WireError,
    check_name,
    decode,
    decode_frame,
    encode,
    encode_frame,
    encode_update,
    encoded_size,
)

KEY = b"a key of 16 byte"
V4 = Address("10.0.0.1", 7946)
V6 = Address("2001:db8::1", 1)


def record(name: str = "a", state: State = State.ALIVE, incarnation: int = 0) -> Record:
    return Record(name, V4, incarnation, state)


MESSAGE = Message(
    Kind.PING,
    2**32 - 1,
    "target.example",
    V6,
    Update(record("me", incarnation=MAX_INCARNATION)),
    (Update(record("b", State.SUSPECT, 3), 1.5), Update(Record("c", V6, 1, State.LEFT), 86400.0)),
)


@pytest.mark.parametrize("key", [None, KEY])
def test_messages_survive_the_trip(key: bytes | None) -> None:
    assert decode(encode(MESSAGE, key), key) == MESSAGE
    updates = (MESSAGE.sender, *MESSAGE.gossip)
    frame = decode_frame(encode_frame(Kind.SYNC, updates, key), key)
    assert (frame.kind, frame.updates) == (Kind.SYNC, updates)


def test_encoded_size_is_exact() -> None:
    for update in (MESSAGE.sender, *MESSAGE.gossip):
        assert encoded_size(update.record) == len(encode_update(update))


def test_every_shortened_message_is_refused() -> None:
    """Except at the end of a gossip record, where a shorter message is a complete one."""
    data = encode(MESSAGE)
    last = len(data) - len(encode_update(MESSAGE.gossip[1]))
    whole = {last, last - len(encode_update(MESSAGE.gossip[0]))}
    for size in range(len(data)):
        if size not in whole:
            with pytest.raises(WireError):
                decode(data[:size])
    frame = encode_frame(Kind.SYNC, MESSAGE.gossip)
    for size in range(len(frame)):
        with pytest.raises(WireError):
            decode_frame(frame[:size])


def broken(**changes: object) -> bytes:
    return encode(replace(MESSAGE, **changes))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"XX" + encode(MESSAGE)[2:],
        encode(MESSAGE)[:2] + b"\x02" + encode(MESSAGE)[3:],  # another version
        encode(MESSAGE)[:3] + b"\x63" + encode(MESSAGE)[4:],  # unknown kind
        encode_frame(Kind.SYNC, ()),  # right format, wrong channel
        encode(MESSAGE) + b"\x00",
        broken(subject="no spaces"),
        broken(subject=""),
        broken(subject="x" * 65),
        broken(subject_address=Address("10.0.0.1", 0)),
        broken(sender=Update(record(incarnation=MAX_INCARNATION + 1))),
        broken(sender=Update(record(state=State.DEAD))),
        encode(MESSAGE, KEY),
    ],
)
def test_invalid_datagrams_are_refused(data: bytes) -> None:
    with pytest.raises(WireError):
        decode(data)


def test_size_limits() -> None:
    data = encode(MESSAGE)
    decode(data, max_size=len(data))
    with pytest.raises(WireError):
        decode(data, max_size=len(data) - 1)
    huge = encode_frame(Kind.SYNC, ())[:-4] + (2**32 - 1).to_bytes(4)
    with pytest.raises(WireError):
        decode_frame(huge)


def test_a_wrong_or_missing_key_is_refused() -> None:
    signed = encode(MESSAGE, KEY)
    for data in (encode(MESSAGE), encode(MESSAGE, b"another key 1234"), signed[:-1], b"", b"x" * 9):
        with pytest.raises(WireError):
            decode(data, KEY)
    for position in range(len(signed)):
        changed = bytearray(signed)
        changed[position] ^= 1
        with pytest.raises(WireError):
            decode(bytes(changed), KEY)


def test_random_input_only_ever_raises_wire_errors() -> None:
    rng = random.Random(7)
    valid = [encode(MESSAGE), encode_frame(Kind.SYNC, MESSAGE.gossip)]
    accepted = 0
    for _ in range(20_000):
        data = bytearray(rng.choice(valid))
        for _ in range(rng.randint(1, 4)):
            match rng.randrange(3) if data else 2:
                case 0:
                    data[rng.randrange(len(data))] = rng.randrange(256)
                case 1:
                    del data[rng.randrange(len(data)) :]
                case 2:
                    data += rng.randbytes(rng.randrange(40))
        for read in (decode, decode_frame):
            try:
                read(bytes(data))
                accepted += 1
            except WireError:
                pass
    assert accepted  # some changes are harmless, so the rest of the decoder was reached too


def test_names() -> None:
    assert check_name("node-1.example_a") == "node-1.example_a"
    for name in ("", "-a", "a b", "a\n", "ä", "x" * 65):
        with pytest.raises(ValueError):
            check_name(name)


# The queue that fills what is left of a datagram


def take(queue: GossipQueue, space: int, limit: int = 5, skip: str = "") -> list[str]:
    chosen = queue.take(space, limit, lambda name: 0.0, skip)
    assert sum(len(encode_update(update)) for update in chosen) <= space
    return [update.record.name for update in chosen]


def test_each_update_is_sent_as_often_as_asked_and_no_more() -> None:
    queue = GossipQueue()
    queue.add(record("a"))
    assert [take(queue, 1000, limit=3) for _ in range(4)] == [["a"], ["a"], ["a"], []]
    assert len(queue) == 0


def test_least_sent_updates_go_first_when_space_is_short() -> None:
    queue = GossipQueue()
    for name in "abcd":
        queue.add(record(name))
    space = 2 * encoded_size(record("a"))
    assert take(queue, space) == ["a", "b"]
    queue.add(record("e"))
    sent = take(queue, space) + take(queue, space)
    assert set(sent) >= {"c", "d", "e"}


def test_a_newer_record_replaces_the_old_one_and_starts_over() -> None:
    queue = GossipQueue()
    queue.add(record("a"))
    take(queue, 1000, limit=2)
    queue.add(record("a", State.SUSPECT))
    assert take(queue, 1000, limit=2) == ["a"]
    assert take(queue, 1000, limit=2) == ["a"]
    assert take(queue, 1000, limit=2) == []


def test_a_member_is_not_told_about_itself_twice() -> None:
    queue = GossipQueue()
    queue.add(record("a"))
    assert take(queue, 1000, skip="a") == []
    assert take(queue, 1000) == ["a"]


def test_the_tag_has_room() -> None:
    assert len(encode(MESSAGE, KEY)) == len(encode(MESSAGE)) + TAG_SIZE
