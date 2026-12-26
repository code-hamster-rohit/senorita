"""Backups that a cluster makes by itself (M7 design, step 7b)::

    [backup]
    folder = "E:/backups"
    every = "1d"
    keep = "30d"

One is due when the newest one in the folder is older than ``every``. So it does not
matter how long the program has been running: one that is restarted often, or that
runs for a moment every day, has its backups, too.
"""

from __future__ import annotations

import datetime as _dt
import logging
import threading
import time
import weakref
from pathlib import Path
from typing import TYPE_CHECKING

from .. import _logs as logs
from ..errors import SenoritaError
from . import backup as _backup

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["Schedule"]

#: Seconds between two looks at the clock, at most: it may be set, and a computer
#: that sleeps does not count.
_LOOK = 60.0
#: Seconds until the next try after a failure: the first time, and at most.
_RETRY = 60.0
_LONGEST_RETRY = 3600.0


class Schedule(threading.Thread):
    """Makes the backups. It holds the cluster weakly, as ``Maintenance`` does: it
    ends when nobody uses the cluster any more, or with ``stop()``."""

    def __init__(self, cluster: Cluster, folder: str) -> None:
        super().__init__(name="senorita-backups", daemon=True)
        self.folder = Path(folder).absolute()
        self._cluster = weakref.ref(cluster)
        self._every = cluster.config.backup_every
        self._stopping = threading.Event()
        #: A backup is being made, or waits for another one to end.
        self.busy = False
        #: When the next one is due, as ``time.time()`` counts. ``None``: nobody has
        #: looked into the folder yet.
        self.due: float | None = None
        #: Why there was none the last time that one was due.
        self.error: str | None = None
        #: Failures since then, in a row.
        self._failures = 0

    def run(self) -> None:
        # One look at least, however soon the program ends.
        while True:
            cluster = self._cluster()
            if cluster is None:
                return
            wait = self._look(cluster)
            del cluster
            if self._stopping.wait(min(wait, _LOOK)):
                return

    def stop(self) -> None:
        """Make no more. One that is being made is completed: a program that runs only
        briefly would never have any otherwise."""
        self._stopping.set()
        if threading.current_thread() is self:
            return
        if self.busy:
            logs.log(logging.INFO, "backup", "waiting for the backup that is being made")
        while self.is_alive():
            self.join(0.5)  # in pieces, so that Ctrl+C can end it

    def _look(self, cluster: Cluster) -> float:
        """Make a backup if one is due. Returns the seconds until the next one is."""
        now = time.time()
        if self.due is None:
            try:
                self.due = self._first(cluster, now)
            except OSError:  # the folder cannot be read. The attempt says why
                self.due = now
        left = self.due - now
        if 0 < left <= max(self._every, _LONGEST_RETRY):  # otherwise the clock was set back
            return left
        self.busy = True
        try:
            with cluster._backing_up:
                _backup.back_up(
                    cluster,
                    self._new_folder(now),
                    incremental=True,
                    full_every=_backup.FULL_EVERY,
                    encryption=None,
                )
        except Exception as error:
            return self._failed(cluster, error)
        finally:
            self.busy = False
        if self.error is not None:
            logs.log(logging.INFO, "backup", "the backups work again")
        self.error, self._failures = None, 0
        self.due = now + self._every
        self._prune(cluster)
        return self._every

    def _new_folder(self, now: float) -> Path:
        name = time.strftime("%Y-%m-%d-%H%M%S", time.localtime(now))
        path, n = self.folder / name, 1
        while path.exists():  # another database's, which was opened in the same second
            n += 1
            path = self.folder / f"{name}-{n}"
        return path

    def _first(self, cluster: Cluster, now: float) -> float:
        """When the first one is due."""
        assert cluster._core is not None
        history = cluster._core.stats()["history"]
        until = _dt.datetime.fromtimestamp(now, _dt.UTC)
        ours = [
            backup.created
            for backup in _backup.list_backups(self.folder)
            # Not one from the future: the clock was wrong when it was made.
            if backup.history == history and backup.created <= until
        ]
        return max(ours).timestamp() + self._every if ours else now

    def _failed(self, cluster: Cluster, error: Exception) -> float:
        wait = min(_RETRY * 2.0**self._failures, _LONGEST_RETRY)
        self._failures += 1
        self.due = time.time() + wait
        cluster._metrics.count("backups.failed")
        message = f"{type(error).__name__}: {error}"
        if message != self.error:  # once, not every time
            self.error = message
            logs.log(
                logging.ERROR,
                "backup",
                f"there is no backup, although one is due: {message}. The next try is in "
                f"{wait:.0f} s",
                folder=str(self.folder),
                # Senorita's own errors, and those about files, say enough.
                exc_info=None if isinstance(error, (SenoritaError, OSError)) else error,
            )
        return wait

    def _prune(self, cluster: Cluster) -> None:
        config = cluster.config
        try:
            _backup.prune(self.folder, config.backup_keep, config.wal_archive)
        except (SenoritaError, OSError) as error:  # such as a file that somebody reads
            logs.log(
                logging.WARNING,
                "prune",
                f"old backups could not be deleted. The next try is after the next backup: {error}",
                folder=str(self.folder),
            )
