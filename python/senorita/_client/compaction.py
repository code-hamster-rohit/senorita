"""``Cluster.compact()``: making the data file smaller (M5 design, section 6)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..errors import InvalidOperation

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["CompactReport"]

#: Versions that one step of vacuum looks at.
VACUUM_BUDGET = 10_000
#: Pages that one step of a compaction moves. Commits wait meanwhile.
COMPACT_PAGES = 64


@dataclass(frozen=True, slots=True)
class CompactReport:
    """What ``Cluster.compact()`` did."""

    #: The size of the data file before, in bytes.
    before: int
    #: Its size after.
    after: int
    #: How many pages were moved.
    moved: int


class Compacting:
    """A compaction in steps, between which others get their turn."""

    def __init__(self, cluster: Cluster) -> None:
        cluster._check_open()
        if cluster._core is None:
            raise InvalidOperation("a cluster in memory has no file that could get smaller")
        cluster._health.check()
        self._cluster = cluster
        self._core = cluster._core
        # Old versions first. A pass may be under way: finish it, then run one.
        self._passes = 2
        self._moved = 0
        self._page_size = int(self._core.stats()["page_size"])
        self._before = self._size()

    def step(self) -> bool:
        """Some of the work. Returns whether that was all of it."""
        self._cluster._health.check()
        if self._passes:
            if self._cluster._engine.vacuum_step(VACUUM_BUDGET):
                self._passes -= 1
                if not self._passes:
                    self._core.start_compaction()
            return False
        finished, moved, _, _ = self._core.compact_step(COMPACT_PAGES)
        self._moved = max(self._moved, moved)
        return finished

    def report(self) -> CompactReport:
        return CompactReport(self._before, self._size(), self._moved)

    def _size(self) -> int:
        return self._core.page_count() * self._page_size
