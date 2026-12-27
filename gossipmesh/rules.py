"""Which claim about a member wins.

Every claim is a `Record`. Records about one member are totally ordered by `precedence`, and a
node always keeps the highest one it has seen. Taking a maximum does not depend on the order in
which claims arrive or on how often they are repeated, so two nodes that have seen the same
claims hold the same record.

1. The higher incarnation wins, whatever the states are.
2. At the same incarnation: left beats dead, dead beats suspect, suspect beats alive.
3. If both are equal, the higher address wins. This only happens when a node restarted at a new
   address and has not yet learned which incarnation its earlier life had reached.

Only a member itself may raise its incarnation. It does so when it hears a claim about itself
that it has to overrule, which is how a wrongly suspected (or even buried) member comes back.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from enum import IntEnum
from typing import NamedTuple


class State(IntEnum):
    """Values are the order of precedence at one incarnation."""

    ALIVE = 0
    SUSPECT = 1
    DEAD = 2
    LEFT = 3

    @property
    def gone(self) -> bool:
        return self >= State.DEAD


class Address(NamedTuple):
    host: str
    port: int

    def __str__(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"

    @classmethod
    def parse(cls, text: str) -> Address:
        """`host:port` or `[v6 host]:port`. The host may be a DNS name."""
        host, separator, port = text.rpartition(":")
        host = host.removeprefix("[").removesuffix("]")
        if not separator or not host or not port.isascii() or not port.isdigit():
            raise ValueError(f"expected host:port, got {text!r}")
        if not 0 <= int(port) <= 65535:
            raise ValueError(f"port out of range in {text!r}")
        return cls(host, int(port))


@dataclass(frozen=True, slots=True)
class Record:
    """One claim: this member, at this address, is in this state at this incarnation."""

    name: str
    address: Address
    incarnation: int
    state: State

    @property
    def precedence(self) -> tuple[int, State, bytes, int]:
        host = ipaddress.ip_address(self.address.host).packed
        return self.incarnation, self.state, host, self.address.port


def wins(new: Record, held: Record | None) -> bool:
    """Whether `new` replaces what a node currently holds about the same member."""
    if held is None:
        return True
    if new.incarnation != held.incarnation:  # the common case, without parsing addresses
        return new.incarnation > held.incarnation
    if new.state != held.state:
        return new.state > held.state
    return new.address != held.address and new.precedence > held.precedence


def must_refute(claim: Record, own: Record) -> bool:
    """Whether a live member has to overrule what others say about it.

    A higher incarnation than its own can only come from an earlier life under the same name.
    """
    return claim.incarnation >= own.incarnation and claim != own
