"""Bytes on the wire, and every check on them.

Datagram: header, sequence number, subject, sender's record, gossip records, optional tag.
Frame (TCP): header, record count, records, optional tag.

`decode` and `decode_frame` raise `WireError` for anything that is not exactly right, and
nothing else. Callers drop such input and count it.
"""

from __future__ import annotations

import functools
import hashlib
import hmac
import ipaddress
import re
import struct
from collections.abc import Iterable
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

from gossipmesh.rules import Address, Record, State

MAGIC = b"GM"
VERSION = 1
TAG_SIZE = 16
MAX_NAME = 64
MAX_INCARNATION = 2**48
MAX_AGE_MS = 2**32 - 1
MAX_FRAME = 4 * 1024 * 1024
MAX_FRAME_RECORDS = 20_000

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_HEADER = struct.Struct("!2sBB")
_RECORD = struct.Struct("!BQIH")
_U32 = struct.Struct("!I")
_U16 = struct.Struct("!H")


class WireError(ValueError):
    """The input is not a valid message."""


class Kind(IntEnum):
    PING = 1
    ACK = 2
    PING_REQ = 3
    NACK = 4
    SYNC = 5
    SYNC_REPLY = 6
    QUERY = 7


DATAGRAMS = frozenset({Kind.PING, Kind.ACK, Kind.PING_REQ, Kind.NACK})


@dataclass(frozen=True, slots=True)
class Update:
    """A record as sent, with how long ago the sender saw the member enter that state."""

    record: Record
    age: float = 0.0


@dataclass(frozen=True, slots=True)
class Message:
    """One datagram. `subject` is the member being probed."""

    kind: Kind
    seq: int
    subject: str
    subject_address: Address
    sender: Update
    gossip: tuple[Update, ...] = ()


@dataclass(frozen=True, slots=True)
class Frame:
    """One side of a full state exchange. In a SYNC the first record is the sender's own."""

    kind: Kind
    updates: tuple[Update, ...] = ()


def check_name(name: str) -> str:
    if len(name) > MAX_NAME or not _NAME.fullmatch(name):
        raise ValueError(
            f"a node name has 1 to {MAX_NAME} letters, digits, dots, dashes or underscores "
            "and starts with a letter or digit"
        )
    return name


def encode(message: Message, key: bytes | None = None) -> bytes:
    return seal(encode_body(message), key)


def encode_body(message: Message) -> bytes:
    """Everything but the tag. More updates may be appended before it is sealed."""
    parts = [
        _HEADER.pack(MAGIC, VERSION, message.kind),
        _U32.pack(message.seq),
        _name(message.subject),
        _address(message.subject_address),
        encode_update(message.sender),
        *(encode_update(update) for update in message.gossip),
    ]
    return b"".join(parts)


def seal(body: bytes, key: bytes | None) -> bytes:
    return body if key is None else body + _tag(body, key)


def encode_frame(kind: Kind, updates: Iterable[Update], key: bytes | None = None) -> bytes:
    records = [encode_update(update) for update in updates]
    parts = [_HEADER.pack(MAGIC, VERSION, kind), _U32.pack(len(records)), *records]
    return seal(b"".join(parts), key)


def encode_update(update: Update) -> bytes:
    record = update.record
    age = min(MAX_AGE_MS, max(0, round(update.age * 1000)))
    head = _RECORD.pack(record.state, record.incarnation, age, record.address.port)
    return head + _host_and_name(record.address.host, record.name)


def encoded_size(record: Record) -> int:
    return _RECORD.size + len(_host_and_name(record.address.host, record.name))


def decode(data: bytes, key: bytes | None = None, max_size: int = 65_507) -> Message:
    if len(data) > max_size:
        raise WireError("datagram too large")
    reader, kind = _open(data, key)
    if kind not in DATAGRAMS:
        raise WireError(f"{kind.name} is not sent as a datagram")
    seq = reader.unpack(_U32)[0]
    subject = reader.name()
    subject_address = reader.address()
    sender = reader.update()
    gossip = []
    while not reader.at_end:
        gossip.append(reader.update())
    if sender.record.state not in (State.ALIVE, State.LEFT):
        raise WireError("a sender can only be alive or leaving")
    return Message(kind, seq, subject, subject_address, sender, tuple(gossip))


def decode_frame(data: bytes, key: bytes | None = None) -> Frame:
    if len(data) > MAX_FRAME:
        raise WireError("frame too large")
    reader, kind = _open(data, key)
    if kind in DATAGRAMS:
        raise WireError(f"{kind.name} is not sent over a stream")
    count = reader.unpack(_U32)[0]
    if count > MAX_FRAME_RECORDS:
        raise WireError("too many records")
    updates = tuple(reader.update() for _ in range(count))
    if not reader.at_end:
        raise WireError("bytes after the last record")
    return Frame(kind, updates)


def _tag(body: bytes, key: bytes) -> bytes:
    return hmac.digest(key, body, hashlib.sha256)[:TAG_SIZE]


def _open(data: bytes, key: bytes | None) -> tuple[_Reader, Kind]:
    """Check the tag before looking at anything else."""
    if key is not None:
        data, tag = data[:-TAG_SIZE], data[-TAG_SIZE:]
        if not hmac.compare_digest(tag, _tag(data, key)):
            raise WireError("missing or wrong HMAC")
    reader = _Reader(data)
    magic, version, kind = reader.unpack(_HEADER)
    if magic != MAGIC:
        raise WireError("not a GossipMesh message")
    if version != VERSION:
        raise WireError(f"unsupported version {version}")
    try:
        return reader, Kind(kind)
    except ValueError:
        raise WireError(f"unknown message kind {kind}") from None


def _name(name: str) -> bytes:
    raw = name.encode("ascii")
    return bytes([len(raw)]) + raw


def _host(host: str) -> bytes:
    packed = ipaddress.ip_address(host).packed
    return bytes([len(packed)]) + packed


def _address(address: Address) -> bytes:
    return _U16.pack(address.port) + _host(address.host)


# The same few members appear in almost every message, so these results are kept.


@functools.lru_cache(4096)
def _host_and_name(host: str, name: str) -> bytes:
    return _host(host) + _name(name)


@functools.lru_cache(4096)
def _checked_address(host: bytes, port: int) -> Address:
    if port == 0:
        raise WireError("port 0 cannot be reached")
    return Address(str(ipaddress.ip_address(host)), port)


@functools.lru_cache(4096)
def _checked_name(raw: bytes) -> str:
    try:
        return check_name(raw.decode("ascii"))
    except ValueError as error:  # UnicodeDecodeError is a ValueError too
        raise WireError("invalid name") from error


@functools.lru_cache(4096)
def _checked_record(state: int, incarnation: int, port: int, host: bytes, name: bytes) -> Record:
    if state > State.LEFT:
        raise WireError(f"unknown state {state}")
    if incarnation > MAX_INCARNATION:
        raise WireError("implausible incarnation")
    return Record(_checked_name(name), _checked_address(host, port), incarnation, State(state))


class _Reader:
    """Reads fields in order and never past the end."""

    __slots__ = ("_data", "_position")

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._position = 0

    @property
    def at_end(self) -> bool:
        return self._position == len(self._data)

    def take(self, size: int) -> bytes:
        end = self._position + size
        if end > len(self._data):
            raise WireError("message ends too early")
        piece = self._data[self._position : end]
        self._position = end
        return piece

    def unpack(self, layout: struct.Struct) -> tuple[Any, ...]:
        return layout.unpack(self.take(layout.size))

    def host(self) -> bytes:
        size = self.take(1)[0]
        if size not in (4, 16):
            raise WireError("an IP address has 4 or 16 bytes")
        return self.take(size)

    def address(self) -> Address:
        port = self.unpack(_U16)[0]
        return _checked_address(self.host(), port)

    def name(self) -> str:
        return _checked_name(self.take(self.take(1)[0]))

    def update(self) -> Update:
        state, incarnation, age, port = self.unpack(_RECORD)
        host = self.host()
        name = self.take(self.take(1)[0])
        return Update(_checked_record(state, incarnation, port, host, name), age / 1000)
