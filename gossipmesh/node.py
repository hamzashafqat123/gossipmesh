"""A real node: the protocol on an asyncio event loop, with one UDP and one TCP socket."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import logging
import random
import socket
import struct
from collections.abc import Callable, Iterable

from gossipmesh.membership import Change, Counters, Membership
from gossipmesh.rules import Address, Record
from gossipmesh.settings import Settings
from gossipmesh.wire import MAX_FRAME, Kind, Update, WireError, decode_frame, encode_frame

log = logging.getLogger("gossipmesh")

SYNC_TIMEOUT = 10.0
MAX_CONNECTIONS = 32
_LENGTH = struct.Struct("!I")


class Node:
    """
    node = await Node.start("a", Address("127.0.0.1", 7946), seeds=[Address("127.0.0.1", 7947)])
    node.members()
    await node.leave()
    """

    def __init__(self, membership: Membership, outside: _Sockets) -> None:
        self._membership = membership
        self._outside = outside

    @classmethod
    async def start(
        cls,
        name: str,
        bind: Address,
        *,
        advertise: Address | None = None,
        seeds: Iterable[Address] = (),
        settings: Settings | None = None,
        on_change: Callable[[Change], None] | None = None,
        rng: random.Random | None = None,
    ) -> Node:
        """Bind UDP and TCP to the same port, and join through any seed that answers.

        Port 0 picks a free port. `advertise` is the address other nodes should use, if it
        differs from the one to bind.
        """
        address = advertise or bind
        ipaddress.ip_address(bind.host)  # raises ValueError for a DNS name
        if ipaddress.ip_address(address.host).is_unspecified:
            raise ValueError(f"other nodes cannot reach {address.host}; set an advertise address")
        outside = _Sockets()
        bound = await outside.open(bind)
        try:
            membership = Membership(
                name,
                Address(address.host, address.port or bound.port),
                outside,
                rng=rng or random.Random(),
                now=asyncio.get_running_loop().time(),
                settings=settings,
                seeds=seeds,
                on_change=on_change,
            )
        except ValueError:
            await outside.close()
            raise
        outside.run(membership)
        return cls(membership, outside)

    @property
    def name(self) -> str:
        return self._membership.me.name

    @property
    def address(self) -> Address:
        return self._membership.me.address

    @property
    def counters(self) -> Counters:
        return self._membership.counters

    @property
    def probing(self) -> str | None:
        """The member this node is probing right now."""
        return self._membership.probing

    @property
    def blocked(self) -> set[Address]:
        """Fault injection for tests and the demo: nothing is sent to these addresses."""
        return self._outside.blocked

    def members(self) -> list[Record]:
        return self._membership.members()

    async def leave(self) -> None:
        """Tell the others and stop. Takes at most a few probe intervals."""
        self._membership.leave(asyncio.get_running_loop().time())
        self._outside.set_timer()
        await self._outside.finished.wait()
        await self.stop()

    async def stop(self) -> None:
        """Stop at once without a word, like a crash. The port is free afterwards."""
        await self._outside.close()


class _Sockets:
    """The `Network` of a real node, and the timer that drives it.

    UDP does not use an asyncio transport. On Windows the default event loop's transport stops
    receiving for good once a datagram went to a closed port, which is exactly what happens
    after another node has crashed. Reading the socket in a loop survives that.
    """

    def __init__(self) -> None:
        self.blocked: set[Address] = set()
        self.closed = False
        self.finished = asyncio.Event()
        """Set when the node has left or was stopped."""
        self._loop = asyncio.get_running_loop()
        self._membership: Membership | None = None
        self._udp: socket.socket | None = None
        self._receiver: asyncio.Task[None] | None = None
        self._tcp: asyncio.Server | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._connections = 0

    async def open(self, bind: Address) -> Address:
        """Bind both sockets to one port.

        Asked for any port, the system picks one that is free for TCP. It may be taken for UDP,
        and Windows reserves whole ranges of neighbours. So the next tries are random.
        """
        family = socket.AF_INET6 if ":" in bind.host else socket.AF_INET
        port = bind.port
        attempts = 1 if port else 50
        while True:
            attempts -= 1
            udp = socket.socket(family, socket.SOCK_DGRAM)
            tcp: asyncio.Server | None = None
            try:
                tcp = await asyncio.start_server(self._serve, bind.host, port)
                port = tcp.sockets[0].getsockname()[1]
                udp.setblocking(False)
                udp.bind((bind.host, port))
            except OSError:
                udp.close()
                if tcp:
                    tcp.close()
                if not attempts:
                    raise
                port = random.randrange(20_000, 60_000)
                continue
            self._udp, self._tcp = udp, tcp
            return Address(bind.host, port)

    def run(self, membership: Membership) -> None:
        self._membership = membership
        self._receiver = self._loop.create_task(self._receive())
        self._tick()

    async def close(self) -> None:
        self.closed = True
        self.finished.set()
        if self._timer:
            self._timer.cancel()
        if self._tcp:
            self._tcp.close()
        tasks = [*self._tasks, *([self._receiver] if self._receiver else [])]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self._udp:  # only now, because the event loop must not watch a closed socket
            self._udp.close()

    # Timer

    def _tick(self) -> None:
        if self._membership and not self.closed:
            try:
                self._membership.tick(self._loop.time())
            finally:  # an error in the application's `on_change` must not stop the clock
                self.set_timer()

    def set_timer(self) -> None:
        if self._timer:
            self._timer.cancel()
        if self._membership is None or self.closed:
            return
        if self._membership.has_left:
            self.finished.set()
        else:
            self._timer = self._loop.call_at(self._membership.next_wakeup(), self._tick)

    # UDP

    def send(self, data: bytes, to: Address) -> None:
        if self._udp is None or self.closed or to in self.blocked:
            return
        # A send that fails is a lost datagram. The missing answer has the right effect.
        with contextlib.suppress(OSError):
            self._udp.sendto(data, to)

    async def _receive(self) -> None:
        assert self._udp and self._membership
        while True:
            try:
                data, source = await self._loop.sock_recvfrom(self._udp, 65_536)
            except OSError as error:
                # On Windows: an earlier datagram went to a port nobody listens on.
                log.debug("UDP receive error: %s", error)
                await asyncio.sleep(0.001)
                continue
            if source is None:
                continue
            try:
                self._membership.on_datagram(data, Address(*source[:2]), self._loop.time())
            except Exception:
                log.exception("error while handling a datagram from %s", source)
            self.set_timer()

    # TCP

    def sync(self, data: bytes, to: Address) -> None:
        if to not in self.blocked and len(self._tasks) < MAX_CONNECTIONS:
            task = self._loop.create_task(self._ask(data, to))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _ask(self, data: bytes, to: Address) -> None:
        try:
            reply = await exchange(data, to)
        except (OSError, TimeoutError, WireError, asyncio.IncompleteReadError) as error:
            log.debug("no state exchange with %s: %r", to, error)
            return
        if self._membership and not self.closed:
            self._membership.on_sync_reply(reply, self._loop.time())
            self.set_timer()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._connections += 1
        try:
            if self._connections > MAX_CONNECTIONS or self._membership is None or self.closed:
                return
            async with asyncio.timeout(SYNC_TIMEOUT):
                request = await _read_frame(reader)
                reply = self._membership.on_sync(request, self._loop.time())
                self.set_timer()
                if reply is not None:
                    writer.write(_LENGTH.pack(len(reply)) + reply)
                    await writer.drain()
        except (OSError, TimeoutError, WireError, asyncio.IncompleteReadError) as error:
            log.debug("state exchange broken off: %r", error)
        finally:
            self._connections -= 1
            writer.close()


async def exchange(data: bytes, to: Address) -> bytes:
    """Send one frame over a new connection and return the frame that comes back."""
    async with asyncio.timeout(SYNC_TIMEOUT):
        reader, writer = await asyncio.open_connection(to.host, to.port)
        try:
            writer.write(_LENGTH.pack(len(data)) + data)
            await writer.drain()
            return await _read_frame(reader)
        finally:
            writer.close()


async def _read_frame(reader: asyncio.StreamReader) -> bytes:
    size = _LENGTH.unpack(await reader.readexactly(_LENGTH.size))[0]
    if size > MAX_FRAME:
        raise WireError("frame too large")
    return await reader.readexactly(size)


async def query(address: Address, key: bytes | None = None) -> tuple[Update, ...]:
    """Ask a node for its member list without joining. The node's own record comes first."""
    return decode_frame(await exchange(encode_frame(Kind.QUERY, (), key), address), key).updates


def own_ip() -> str:
    """This host's address as its own name resolves, which is right inside a container."""
    return socket.gethostbyname(socket.gethostname())
