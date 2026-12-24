"""What one operation may take: time, and memory for what it has to hold
(plan 8.10; M4 design 5.1)."""

from __future__ import annotations

import math
from time import monotonic
from typing import Any

from ..errors import ResourceLimitExceeded

__all__ = ["MOST_RECORDS", "Budget", "size_of"]

#: No collection holds as many records, so a greater ``skip``, ``limit`` or batch
#: asks for the same as this one. Python's iterators refuse numbers of 2**63 and
#: more, and the engine those of 2**64. The sum of two of these is still accepted.
MOST_RECORDS = 2**60


class Budget:
    """The time and memory limits of one operation.

    Loops over records compare the clock with ``deadline`` every few records.
    They write the comparison out, because a method call costs twice as much::

        if monotonic() > budget.deadline:
            raise budget.out_of_time()

    A cursor moves ``deadline`` back by the time its reader takes between two
    records: only the operation's own time counts.
    """

    __slots__ = ("began", "deadline", "memory", "stats", "timeout")

    def __init__(self, timeout: float, memory: int) -> None:
        self.timeout = timeout  # seconds
        #: Bytes that one sort or group may hold, counted as in storage. The
        #: Python objects take several times as much.
        self.memory = memory
        self.deadline = math.inf  # on the clock of ``monotonic()``
        self.began = 0.0  # likewise; a cursor moves it with the deadline
        #: What the operation's (first) query did, for the log of slow ones.
        self.stats: Any = None

    def start(self) -> None:
        self.began = monotonic()
        self.deadline = self.began + self.timeout

    def pause(self, seconds: float) -> None:
        """This much time does not count: somebody else took it."""
        self.deadline += seconds
        self.began += seconds

    def check(self) -> None:
        """Raise if the time is up."""
        if monotonic() > self.deadline:
            raise self.out_of_time()

    def out_of_time(self) -> ResourceLimitExceeded:
        return ResourceLimitExceeded(
            f"the operation took longer than its time limit ({self.timeout:g}s) and was "
            "stopped. An index, a narrower filter or a limit may help; timeout= for one "
            "call, or [limits] query_timeout, allows more time"
        )

    def out_of_memory(self, what: str) -> ResourceLimitExceeded:
        return ResourceLimitExceeded(
            f"{what} would hold more than sort_memory_limit ({self.memory} bytes) in memory. "
            "Narrow the filter or add a limit, sort in the order of an index, or raise "
            "[limits] sort_memory_limit"
        )


def size_of(value: Any) -> int:
    """About the size of ``value`` in a stored record, without encoding it."""
    if isinstance(value, (str, bytes)):
        return 5 + len(value)
    if isinstance(value, dict):
        return 5 + sum(5 + len(name) + size_of(item) for name, item in value.items())
    if isinstance(value, (list, tuple)):
        return 5 + sum(map(size_of, value))
    return 9
