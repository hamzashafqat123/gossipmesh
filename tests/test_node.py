"""Real sockets on the loopback interface, with several nodes in one event loop.

No test here depends on speed: each waits for a condition with a deadline that is far away.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import socket
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest

from gossipmesh.node import Node, exchange, query
from gossipmesh.rules import Address, State
from gossipmesh.settings import Settings
from gossipmesh.wire import Kind, encode_frame

ANY = Address("127.0.0.1", 0)
FAST = Settings(probe_interval=0.2, probe_timeout=0.06, sync_interval=2.0)
KEY = b"0123456789abcdef"

Start = Callable[..., Awaitable[Node]]


@pytest.fixture
async def start() -> AsyncIterator[Start]:
    nodes: list[Node] = []

    async def start(name: str, *seeds: Node, key: bytes | None = None, bind: Address = ANY) -> Node:
        settings = Settings(
            probe_interval=FAST.probe_interval,
            probe_timeout=FAST.probe_timeout,
            sync_interval=FAST.sync_interval,
            key=key,
        )
        addresses = [seed.address for seed in seeds]
        nodes.append(await Node.start(name, bind, seeds=addresses, settings=settings))
        return nodes[-1]

    yield start
    for node in nodes:
        await node.stop()


async def until(condition: Callable[[], bool], what: str) -> None:
    try:
        async with asyncio.timeout(90):
            while not condition():  # noqa: ASYNC110
                await asyncio.sleep(0.02)
    except TimeoutError:
        pytest.fail(f"still not true after 90 s: {what}")


def alive(node: Node) -> set[str]:
    return {record.name for record in node.members() if record.state is State.ALIVE}


def state(node: Node, name: str) -> State | None:
    return next((record.state for record in node.members() if record.name == name), None)


async def test_nodes_join_through_any_member_and_notice_a_crash(start: Start) -> None:
    a = await start("a")
    b = await start("b", a)
    c = await start("c", b)
    d = await start("d", c)
    everyone = {"a", "b", "c", "d"}
    await until(lambda: all(alive(node) == everyone for node in (a, b, c, d)), "all joined")
    await b.stop()
    # On Windows, pings to the closed port come back as errors on the sender's own socket.
    await until(
        lambda: all(state(node, "b") is State.DEAD for node in (a, c, d)), "the crash is noticed"
    )
    await until(lambda: all(alive(node) == {"a", "c", "d"} for node in (a, c, d)), "others live")


async def test_leaving_and_coming_back_at_the_same_address(start: Start) -> None:
    a = await start("a")
    b = await start("b", a)
    await until(lambda: alive(a) == alive(b) == {"a", "b"}, "joined")
    await b.leave()
    await until(lambda: state(a, "b") is State.LEFT, "the goodbye arrived")
    again = await start("b", a, bind=b.address)
    await until(lambda: alive(a) == alive(again) == {"a", "b"}, "back again")
    assert next(r for r in a.members() if r.name == "b").incarnation >= 1


async def test_garbage_does_not_stop_a_node(start: Start) -> None:
    a = await start("a")
    b = await start("b", a)
    rng = random.Random(1)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as attacker:
        for size in [0, 1, 4, 100, 1201, 9000, 60_000]:
            attacker.sendto(rng.randbytes(size), a.address)
    for data in (b"", b"\x00", b"\xff" * 8, b"\x00\x00\x00\x05GM", b"\x00\x00\x00\x02hi"):
        reader, writer = await asyncio.open_connection(*a.address)
        writer.write(data)
        writer.write_eof()
        async with asyncio.timeout(60):
            with contextlib.suppress(ConnectionError):
                assert await reader.read() == b""
        writer.close()
    await until(lambda: a.counters.rejected >= 5, "bad input was seen and counted")
    await until(lambda: alive(a) == alive(b) == {"a", "b"}, "the cluster still works")


async def test_nodes_with_different_keys_ignore_each_other(start: Start) -> None:
    a = await start("a", key=KEY)
    b = await start("b", a, key=KEY)
    stranger = await start("x", a)
    other_key = await start("y", a, key=KEY[::-1])
    await until(lambda: alive(a) == alive(b) == {"a", "b"}, "the keyed nodes joined")
    await until(lambda: a.counters.rejected >= 4, "strangers were turned away")
    assert alive(a) == {"a", "b"}
    assert alive(stranger) == {"x"}
    assert alive(other_key) == {"y"}
    assert {update.record.name for update in await query(a.address, KEY)} == {"a", "b"}
    with pytest.raises(asyncio.IncompleteReadError):
        await query(a.address)


async def test_a_blocked_network_splits_and_heals(start: Start) -> None:
    a = await start("a")
    b = await start("b", a)
    await until(lambda: alive(a) == alive(b) == {"a", "b"}, "joined")
    a.blocked.add(b.address)
    b.blocked.add(a.address)
    await until(
        lambda: state(a, "b") is State.DEAD and state(b, "a") is State.DEAD, "both sides give up"
    )
    a.blocked.clear()
    b.blocked.clear()
    await until(lambda: alive(a) == alive(b) == {"a", "b"}, "together again")


async def test_ports_are_free_again_after_stopping(start: Start) -> None:
    a = await start("a")
    with pytest.raises(OSError):
        await Node.start("b", a.address)
    await a.stop()
    await start("c", bind=a.address)


async def test_an_address_nobody_can_reach_is_refused() -> None:
    with pytest.raises(ValueError, match="advertise"):
        await Node.start("a", Address("0.0.0.0", 0))
    with pytest.raises(ValueError, match="localhost"):
        await Node.start("a", Address("localhost", 0))
    with pytest.raises(ValueError, match="name"):
        await Node.start("not a name", ANY)


async def test_an_error_in_the_application_does_not_stop_the_node(start: Start) -> None:
    calls = 0

    def fail(change: object) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("application bug")

    a = await start("a")
    asyncio.get_running_loop().set_exception_handler(lambda loop, context: None)
    b = await Node.start("b", ANY, seeds=[a.address], settings=FAST, on_change=fail)
    try:
        await until(lambda: alive(a) == alive(b) == {"a", "b"}, "joined")
        await a.stop()
        await until(lambda: state(b, "a") is State.DEAD, "it still notices a crash")
        assert calls >= 3
    finally:
        await b.stop()


async def test_an_empty_exchange_is_answered(start: Start) -> None:
    a = await start("a")
    reply = await exchange(encode_frame(Kind.SYNC, ()), a.address)
    assert reply
