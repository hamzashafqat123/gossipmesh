"""Updates waiting to ride along on pings and acks."""

from __future__ import annotations

from collections.abc import Callable

from gossipmesh.rules import Record
from gossipmesh.wire import Update, encoded_size


class GossipQueue:
    """Holds the newest record per member and how often it was sent.

    Least-sent records go first, so in a burst of changes every one of them gets out at least a
    few times before any is repeated for the tenth.
    """

    def __init__(self) -> None:
        self._waiting: dict[str, tuple[int, Record]] = {}

    def __len__(self) -> int:
        return len(self._waiting)

    def add(self, record: Record) -> None:
        """Queue a record, replacing an older one about the same member."""
        self._waiting.pop(record.name, None)
        self._waiting[record.name] = (0, record)

    def discard(self, name: str) -> None:
        self._waiting.pop(name, None)

    def take(
        self, space: int, limit: int, age_of: Callable[[str], float], skip: str = ""
    ) -> list[Update]:
        """Records that fit in `space` bytes. Each is dropped after `limit` sends."""
        chosen: list[Update] = []
        for name, (sent, record) in sorted(self._waiting.items(), key=lambda item: item[1][0]):
            if sent >= limit:
                del self._waiting[name]
                continue
            if name == skip:
                continue
            size = encoded_size(record)
            if size > space:
                continue
            space -= size
            chosen.append(Update(record, age_of(name)))
            if sent + 1 >= limit:
                del self._waiting[name]
            else:
                self._waiting[name] = (sent + 1, record)
        return chosen
