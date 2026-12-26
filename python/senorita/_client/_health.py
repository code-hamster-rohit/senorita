"""Whether a cluster may be written to (M5 design, section 7).

It goes read-only when writing could make something worse: the disk is nearly
full, something stored is damaged, or a sync failed. Reading always goes on.
Room on the disk brings writing back by itself. The other two need a person.
"""

from __future__ import annotations

import datetime as _dt
import logging
import shutil
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .. import _logs as logs
from ..errors import DiskFullError, InvalidOperation, ReadOnlyError

__all__ = ["Health"]

DISK_FULL = "disk full"
DAMAGE = "damage"
FAILED_SYNC = "failed sync"

#: The more serious, the later.
_CAUSES = (DISK_FULL, DAMAGE, FAILED_SYNC)

_ADVICE = {
    DISK_FULL: "It goes on by itself once there is room on the disk",
    DAMAGE: "Try cluster.repair(), restore a backup, or bring what can be read into a new "
    "cluster with senorita.salvage(). cluster.resume_writes() goes on regardless",
    FAILED_SYNC: "Close the cluster and open it again: that recovers it from the log",
}


@dataclass(frozen=True, slots=True)
class _Trouble:
    cause: str
    reason: str
    since: _dt.datetime


class Health:
    """The health of one cluster. ``core`` and ``path`` are ``None`` in memory,
    where nothing of this can happen."""

    def __init__(self, core: Any, path: Path | None, min_free: int, segment: int) -> None:
        self._core = core
        self._path = path
        self._min_free = min_free
        #: The log needs this much to go on.
        self._room = max(min_free + min_free // 4, 2 * segment)
        self._trouble: _Trouble | None = None
        self._lock = threading.Lock()
        self._allowed = threading.local()

    # --- for writers --------------------------------------------------------------------

    def check(self) -> None:
        """Raise ``ReadOnlyError`` if nothing may be written now."""
        if self._core is None:
            return
        trouble = self._trouble
        if trouble is None or trouble.cause == DISK_FULL:
            found = self._core.trouble()  # reads find damage, too
            if found is not None:
                trouble = self._enter(*found)
        if trouble is not None and not getattr(self._allowed, "yes", False):
            raise ReadOnlyError(
                f"the cluster is read-only since {trouble.since:%Y-%m-%d %H:%M:%S} UTC "
                f"({trouble.cause}): {trouble.reason}. {_ADVICE[trouble.cause]}"
            )

    def failed(self, error: BaseException) -> None:
        """Writing raised ``error``: is there a reason to stop?"""
        if self._core is None or self._core.closed:
            return
        found = self._core.trouble()
        if found is not None:
            self._enter(*found)
        elif isinstance(error, DiskFullError):
            self._enter(DISK_FULL, "a write found the disk full")

    @contextmanager
    def allow(self) -> Iterator[None]:
        """This thread may write although the cluster is read-only, to repair
        it."""
        before = getattr(self._allowed, "yes", False)
        self._allowed.yes = True
        try:
            yield
        finally:
            self._allowed.yes = before

    # --- for the maintenance thread --------------------------------------------------------

    def look(self) -> None:
        """Look at the disk, and for trouble that nobody reported yet."""
        if self._core is None:
            return
        found = self._core.trouble()
        if found is not None:
            self._enter(*found)
            return
        free = self.disk_free()
        if free is None:
            return
        trouble = self._trouble
        if trouble is None and free < self._min_free:
            mib = 2**20
            self._enter(
                DISK_FULL,
                f"{free // mib} MiB are left on the disk, and min_free_space is "
                f"{self._min_free // mib} MiB",
            )
        elif trouble is not None and trouble.cause == DISK_FULL and free >= self._room:
            self._leave("there is room on the disk again")

    def disk_free(self) -> int | None:
        """Bytes left on the cluster's disk."""
        if self._path is None:
            return None
        try:
            return shutil.disk_usage(self._path).free
        except OSError:
            return None

    # --- changes --------------------------------------------------------------------------

    def _enter(self, cause: str, reason: str) -> _Trouble:
        with self._lock:
            trouble = self._trouble
            if trouble and _CAUSES.index(cause) <= _CAUSES.index(trouble.cause):
                return trouble
            trouble = _Trouble(cause, reason, _dt.datetime.now(_dt.UTC))
            self._trouble = trouble
        logs.log(
            logging.ERROR,
            "read-only",
            f"the cluster is read-only now ({cause}): {reason}. {_ADVICE[cause]}",
            cause=cause,
            reason=reason,
        )
        return trouble

    def _leave(self, why: str) -> None:
        with self._lock:
            if self._trouble is None:
                return
            self._trouble = None
        logs.log(logging.WARNING, "writable", f"the cluster can be written to again: {why}")

    def resume(self, why: str) -> None:
        """Write again, whatever was wrong."""
        if self._core is None:
            return
        found = self._core.trouble()
        if found is not None and found[0] == FAILED_SYNC:
            raise InvalidOperation(
                "after a failed sync, nothing can be made durable until the cluster is closed "
                "and opened again"
            )
        self._core.forget_damage()
        self._leave(why)

    # --- for everybody ----------------------------------------------------------------------

    @property
    def cause(self) -> str | None:
        """Why nothing may be written; ``None`` if it may."""
        trouble = self._trouble
        return None if trouble is None else trouble.cause

    @property
    def read_only(self) -> bool:
        return self._trouble is not None

    def status(self) -> dict[str, Any]:
        trouble = self._trouble
        if trouble is None:
            return {"status": "ok", "read_only": False}
        return {
            "status": "read-only",
            "read_only": True,
            "cause": trouble.cause,
            "reason": trouble.reason,
            "since": trouble.since,
            "advice": _ADVICE[trouble.cause],
        }
