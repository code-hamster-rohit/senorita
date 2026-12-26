"""Counting and timing what a cluster does (M5 design, section 9).

Every operation on a collection is timed. The times go into histograms that
live in the extension: recording takes a fraction of a microsecond and no lock.
A slow operation is logged, with its plan and the shape of its filter.
"""

from __future__ import annotations

import logging
import threading
from collections import Counter
from collections.abc import Iterator
from time import perf_counter_ns
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from .. import _logs as logs
from .._core import Histogram, NotAtOnce
from .._query.text import Template, changes, condition
from ._hints import MANY, Hints

if TYPE_CHECKING:
    from .._query.limits import Budget
    from .collection import Collection

__all__ = ["OPERATIONS", "Metrics", "Timed", "Timer", "prometheus"]

OPERATIONS = ("insert", "find", "count", "distinct", "aggregate", "update", "delete", "commit")


class Metrics:
    """The counters of one cluster, since it was opened."""

    def __init__(self, threshold: float, redact: bool) -> None:
        self.latency = {name: Histogram() for name in OPERATIONS}
        self._threshold = threshold * 1e9
        self._values = not redact
        # Re-entrant: a cursor that is garbage-collected is finished from within
        # whatever this thread is doing, which may be counting.
        self._lock = threading.RLock()
        self._counts: Counter[str] = Counter()
        #: Indexes that would help.
        self.hints = Hints()

    def count(self, what: str, n: int = 1) -> None:
        with self._lock:
            self._counts[what] += n

    def counts(self) -> Counter[str]:
        with self._lock:
            return self._counts.copy()

    def slow(self, nanoseconds: int) -> bool:
        """Whether an operation that took so long is for the log."""
        return nanoseconds >= self._threshold

    def finish(
        self,
        name: str,
        nanoseconds: int,
        error: BaseException | None,
        coll: Collection | None = None,
        budget: Budget | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """An operation is over."""
        stats = None if budget is None else budget.stats
        if (
            error is None
            and nanoseconds < self._threshold
            and (stats is None or stats.records_examined < MANY)
        ):  # as nearly always
            self.latency[name].record(max(nanoseconds, 0))
            return
        if isinstance(error, Exception):
            if isinstance(error, NotAtOnce):
                return  # a thread begins it again
            self.count(f"errors.{name}")
        self.latency[name].record(max(nanoseconds, 0))
        if stats is not None and stats.records_examined >= MANY:
            assert coll is not None
            self.hints.note(coll, details or {}, stats)
        if self.slow(nanoseconds):
            self.count("slow")
            if logs.slow.isEnabledFor(logging.WARNING):
                self._log(name, nanoseconds, error, coll, budget, details or {})

    def _log(
        self,
        name: str,
        nanoseconds: int,
        error: BaseException | None,
        coll: Collection | None,
        budget: Budget | None,
        details: dict[str, Any],
    ) -> None:
        facts: dict[str, Any] = {"operation": name, "ms": round(nanoseconds / 1e6, 3)}
        where = ""
        if coll is not None:
            facts["collection"] = coll.full_name
            where = f" on {coll.full_name}"
        stats = budget.stats if budget is not None else None
        if stats is not None:
            facts |= {
                "plan": stats.plan,
                "index": stats.winning_index,
                "sorted_in_memory": stats.sort_in_memory,
                "keys_examined": stats.keys_examined,
                "records_examined": stats.records_examined,
                "returned": stats.returned,
            }
            how = stats.plan if stats.winning_index is None else f"index {stats.winning_index}"
            where += f" ({how}, {stats.records_examined} records examined)"
        for what, value in details.items():
            if what == "find":
                continue
            if isinstance(value, Template):
                value = changes(value) if what == "update" else condition(value)
            if what in ("records", "function"):
                facts[what] = value
            elif value is not None:
                facts[what] = logs.shape(value, self._values)
        if error is not None:
            facts["error"] = type(error).__name__
        logs.log(
            logging.WARNING,
            "slow operation",
            f"slow {name}{where}: {facts['ms']:g} ms",
            to=logs.slow,
            **facts,
        )


class Timer:
    """Times a block: ``with Timer(coll, "update", budget, filter=...):``."""

    __slots__ = ("_budget", "_coll", "_details", "_name", "_start")

    def __init__(
        self, coll: Collection, name: str, budget: Budget | None = None, **details: Any
    ) -> None:
        self._coll = coll
        self._name = name
        self._budget = budget
        self._details = details

    def __enter__(self) -> Self:
        self._start = perf_counter_ns()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        took = perf_counter_ns() - self._start
        metrics = self._coll.database.cluster._metrics
        metrics.finish(self._name, took, exc, self._coll, self._budget, self._details)


class Timed(Timer):
    """A :class:`Timer` for an operation with limits. ``with`` gives its budget,
    and starts the clock of that, too."""

    __slots__ = ()

    def __enter__(self) -> Budget:  # type: ignore[override]
        super().__enter__()
        budget = self._budget
        assert budget is not None
        budget.start()
        return budget


_QUANTILES = {"p50": "0.5", "p95": "0.95", "p99": "0.99", "p999": "0.999"}


def prometheus(metrics: dict[str, Any]) -> str:
    """``Cluster.metrics()`` in the text format that Prometheus reads."""
    return "\n".join(_lines(metrics)) + "\n"


def _lines(metrics: dict[str, Any]) -> Iterator[str]:
    def block(name: str, kind: str, text: str, rows: list[tuple[str, Any]]) -> Iterator[str]:
        rows = [(labels, value) for labels, value in rows if value is not None]
        if rows:
            yield f"# HELP senorita_{name} {text}"
            yield f"# TYPE senorita_{name} {kind}"
            for labels, value in rows:
                number = int(value) if isinstance(value, bool) else value
                yield f"senorita_{name}{labels} {number}"

    def summary(name: str, text: str, rows: dict[str, dict[str, float]]) -> Iterator[str]:
        yield f"# HELP senorita_{name} {text}"
        yield f"# TYPE senorita_{name} summary"
        for label, times in rows.items():
            for key, quantile in _QUANTILES.items():
                comma = "," if label else ""
                yield f'senorita_{name}{{{label}{comma}quantile="{quantile}"}} {times[key]}'
            labels = f"{{{label}}}" if label else ""
            yield f"senorita_{name}_sum{labels} {times['sum']}"
            yield f"senorita_{name}_count{labels} {times['count']}"

    operations = metrics["operations"]
    yield from summary(
        "operation_seconds",
        "Time that operations took.",
        {f'operation="{name}"': times for name, times in operations.items()},
    )
    yield from block(
        "operation_errors_total",
        "counter",
        "Operations that raised an error.",
        [(f'{{operation="{name}"}}', times["errors"]) for name, times in operations.items()],
    )
    simple = [
        ("slow_operations_total", "counter", "Operations slower than the threshold.", "slow"),
        ("commits_total", "counter", "Commits.", "commits.done"),
        ("conflicts_total", "counter", "Commits refused because of another.", "commits.conflicts"),
        ("read_only", "gauge", "1 while the cluster is read-only.", "health.read_only"),
        ("open_snapshots", "gauge", "Transactions and cursors.", "snapshots.open"),
        ("oldest_snapshot_seconds", "gauge", "Age of the oldest.", "snapshots.oldest_age"),
        ("expired_records_total", "counter", "Records deleted by TTL.", "expired_deleted"),
        ("cache_hits_total", "counter", "Pages found in the cache.", "cache.hits"),
        ("cache_misses_total", "counter", "Pages read from the disk.", "cache.misses"),
        ("cache_dirty_pages", "gauge", "Changed pages in the cache.", "cache.dirty_pages"),
        ("log_written_bytes_total", "counter", "Written to the log.", "log.written_bytes"),
        ("log_bytes", "gauge", "Log since the last checkpoint.", "log.since_checkpoint_bytes"),
        ("checkpoints_total", "counter", "Checkpoints.", "checkpoints.done"),
        ("checkpoint_failures_total", "counter", "Failed checkpoints.", "checkpoints.failed"),
        ("checkpoint_age_seconds", "gauge", "Since the last one.", "checkpoints.age"),
        ("file_bytes", "gauge", "Size of the data file.", "storage.file_bytes"),
        ("free_bytes", "gauge", "Unused space in it.", "storage.free_bytes"),
        ("disk_free_bytes", "gauge", "Space left on the disk.", "storage.disk_free_bytes"),
        ("archive_behind_bytes", "gauge", "Log not archived yet.", "archive.behind_bytes"),
        ("backup_age_seconds", "gauge", "Since the last backup.", "backups.age"),
        ("backup_failures_total", "counter", "Scheduled backups that failed.", "backups.failed"),
        ("scrubbed_pages_total", "counter", "Pages checked on the disk.", "scrub.checked"),
        ("damaged_pages_total", "counter", "Damaged pages found.", "scrub.damaged"),
    ]
    for name, kind, text, path in simple:
        value: Any = metrics
        for part in path.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        yield from block(name, kind, text, [("", value)])
    log = metrics.get("log")
    if log is not None:
        yield from summary(
            "log_sync_seconds", "Time that syncs of the log took.", {"": log["sync"]}
        )
    latch = metrics.get("latch")
    if latch is not None:
        yield from summary(
            "latch_held_seconds",
            "Time that the storage engine's latch was held alone, by holder.",
            {f'holder="{name}"': times for name, times in latch["held"].items()},
        )
        yield from summary(
            "latch_wait_seconds",
            "Time spent waiting for the storage engine's latch, by who waited.",
            {f'holder="{name}"': times for name, times in latch["waited"].items()},
        )
