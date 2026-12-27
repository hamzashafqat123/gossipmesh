"""Timing and limits, and the detection bound that follows from them."""

from __future__ import annotations

import math
from dataclasses import dataclass, field

MIN_DATAGRAM = 512
MAX_DATAGRAM = 65_507


@dataclass(frozen=True, slots=True)
class Settings:
    """All times are in seconds. Every node of a cluster should use the same settings."""

    probe_interval: float = 1.0
    """One member is probed in each interval."""
    probe_timeout: float = 0.3
    """How long to wait for a direct answer before asking others for help."""
    helpers: int = 3
    """How many other members are asked to try."""
    suspicion_factor: int = 2
    """A suspect has factor * log2(N) intervals to defend itself."""
    gossip_factor: int = 3
    """Each update is sent factor * log2(N) times by each node."""
    max_doubt: int = 2
    """How far a node that doubts its own network stretches its patience with suspects."""
    sync_interval: float = 10.0
    """Average time between full state exchanges."""
    forget_after: float = 24 * 3600.0
    """How long dead and departed members are remembered."""
    max_datagram: int = 1200
    """Fits an IPv6 path of 1280 bytes with headers, so datagrams are not fragmented."""
    key: bytes | None = field(default=None, repr=False)
    """Shared secret. When set, messages without a valid HMAC are dropped."""

    def __post_init__(self) -> None:
        if not 0 < self.probe_timeout < self.probe_interval:
            raise ValueError("probe_timeout must be above 0 and below probe_interval")
        if self.helpers < 0 or self.gossip_factor < 0 or self.max_doubt < 0:
            raise ValueError("helpers, gossip_factor and max_doubt must not be negative")
        if self.suspicion_factor < 1:
            raise ValueError("suspicion_factor must be at least 1")
        if self.sync_interval <= 0:
            raise ValueError("sync_interval must be above 0")
        if self.forget_after < 10 * self.sync_interval:
            raise ValueError("forget_after must be at least ten times sync_interval")
        if not MIN_DATAGRAM <= self.max_datagram <= MAX_DATAGRAM:
            raise ValueError(f"max_datagram must be from {MIN_DATAGRAM} to {MAX_DATAGRAM}")
        if self.key is not None and len(self.key) < 16:
            raise ValueError("the shared key must have at least 16 bytes")

    def sends_per_update(self, members: int) -> int:
        return self.gossip_factor * _log(members)

    def suspicion_timeout(self, members: int) -> float:
        return self.suspicion_factor * _log(members) * self.probe_interval

    def detection_bound(self, members: int) -> float:
        """Longest time a live node can take to notice a crash, even if no gossip reaches it.

        Each node visits its N - 1 peers in rounds, in a new order every round. Two visits to
        the same peer start at most 2(N - 1) - 1 intervals apart, and a probe takes one interval
        to fail. Then the suspicion has to run out, at the longest a node may stretch it.
        """
        visits = 2 * (members - 1) * self.probe_interval
        return visits + (1 + self.max_doubt) * self.suspicion_timeout(members)


def _log(members: int) -> int:
    return max(1, math.ceil(math.log2(members + 1)))
