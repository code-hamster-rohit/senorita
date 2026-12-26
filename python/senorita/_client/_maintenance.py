"""The upkeep of an open cluster: one thread that does a little of everything,
every half second.

* **snapshots:** expire transactions and cursors that were open too long.
* **health:** look at the disk, and for damage that a read came across.
* **archive:** copy new log to ``wal_archive``.
* **checkpoints:** every ``checkpoint_interval`` if something was written, and
  once the log holds ``checkpoint_wal_size``.
* **vacuum:** remove versions that nobody can read any more.
* **expiry:** delete the records that have expired.
* **encryption, compaction:** go on with what an earlier program left unfinished.
* **scrubbing:** read some pages from the disk, to find damage in time.
* **hints:** log which indexes are missing.

A job that fails is logged, shows in ``Cluster.health()``, and is tried again
later. The others go on. While the cluster is read-only, only the jobs that do
no harm then run.
"""

from __future__ import annotations

import logging
import math
import random
import threading
import time
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from .. import _logs as logs
from .._config import Config
from ..errors import SenoritaError
from . import _catalog, _indexes, _ttl
from ._health import DISK_FULL
from .compaction import COMPACT_PAGES, VACUUM_BUDGET
from .encryption import PAUSE
from .transaction import _expired_message

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["Lease", "LeaseKind", "Maintenance", "archive"]

#: Seconds between two rounds.
INTERVAL = 0.5
#: Seconds that one job may take per round, if there is much to do.
_SECONDS = 0.25
#: At least so many seconds between two looks for expired records.
_EXPIRY_PAUSE = 5.0
#: Records deleted per transaction.
_EXPIRY_BATCH = 500
#: Pages read from the disk per round, at most.
_SCRUB_PAGES = 512
#: After a failure, a job waits longer and longer, up to so many seconds.
_LONGEST_WAIT = 60.0

LeaseKind = Literal["operation", "cursor", "transaction"]


class Lease:
    """How long a snapshot the cluster handed out may stay open, by ``kind``:

    * ``operation``: a single call's. It ends with the call, so it never expires.
    * ``transaction``: expires ``max_txn_duration`` after it was taken.
    * ``cursor``: expires once the cursor goes unread for
      ``cursor_idle_timeout``. Each ``next()`` sets ``read``, and every
      maintenance round turns that into ``used``, the time of the round:
      setting a flag costs a cursor less per record than reading the clock,
      and the timeout needs no finer precision than one round.

    ``expired`` is the error message once the snapshot has expired.
    """

    __slots__ = ("expired", "kind", "read", "taken", "used")

    def __init__(self, kind: LeaseKind) -> None:
        self.kind = kind
        self.taken = self.used = time.monotonic()
        self.read = False
        self.expired: str | None = None

    def tick(self, now: float, config: Config) -> str | None:
        """One maintenance round at time ``now``: the error message if the
        snapshot must expire now, else ``None``."""
        if self.kind == "transaction":
            if now - self.taken > config.max_txn_duration:
                return _expired_message(config.max_txn_duration)
        elif self.kind == "cursor":
            if self.read:
                self.read = False
                self.used = now
            elif now - self.used > config.cursor_idle_timeout:
                return (
                    "the cursor expired: it went unread for longer than cursor_idle_timeout "
                    f"({config.cursor_idle_timeout:g}s), so it no longer keeps the versions it "
                    "reads; run the query again"
                )
        return None


_ARCHIVE_NOTES = {
    "gap": "log is missing in the archive, because the cluster ran without it for a while. "
    "Backups from before that cannot be brought further: take a new one now",
    "new history": "the log archive goes on in a new folder, because an older copy of the "
    "cluster's files was put back. Backups from before belong to the old one: take a new one now",
}


def archive(cluster: Cluster) -> None:
    """Copy new log to the archive. The first time, this opens it."""
    core, folder = cluster._core, cluster.config.wal_archive
    if core is None or folder is None:
        return
    if core.archive_upto() is None:
        start = core.start_archive(Path(folder).absolute())
        if start in _ARCHIVE_NOTES:
            logs.log(logging.WARNING, "archive", _ARCHIVE_NOTES[start], found=start)
    core.archive_step()


@dataclass(slots=True)
class _Job:
    name: str
    run: Callable[[Cluster], None]
    #: Also while the cluster is read-only.
    always: bool = False
    failures: int = 0  # in a row
    retry_at: float = 0.0
    error: str | None = None


class Maintenance(threading.Thread):
    """Holds the cluster weakly, so that one nobody closed can still be garbage
    collected: the thread then ends. ``stop()`` ends it, too."""

    def __init__(self, cluster: Cluster) -> None:
        super().__init__(name="senorita-maintenance", daemon=True)
        self._cluster = weakref.ref(cluster)
        self._stopping = threading.Event()
        # With an archive, start at once: a program may run only briefly.
        self._pause = INTERVAL if cluster.config.wal_archive is None else 0.0
        self._archive = _Job("archive", archive, always=True)
        self._jobs = [
            _Job("snapshots", _expire_snapshots, always=True),
            _Job("health", lambda cluster: cluster._health.look(), always=True),
            self._archive,
            _Job("checkpoints", _checkpoint, always=True),
            _Job("vacuum", self._vacuum),
            _Job("expiry", self._expire_records),
            _Job("encryption", lambda cluster: cluster._encryption._go_on(_SECONDS)),
            _Job("compaction", _compact),
            _Job("scrubbing", self._scrub),
            _Job("hints", lambda cluster: cluster._metrics.hints.tell(cluster), always=True),
        ]
        #: Failures since the cluster was opened.
        self.failures = 0
        #: ``Cluster._commits`` when the last whole vacuum pass began.
        self.vacuumed_at = 0
        self._expiry_at = 0.0
        self._scrubbed_at: float | None = None
        self._scrub_page = 0
        self._pages_due = 0.0

    def run(self) -> None:
        while not self._stopping.wait(self._pause):
            self._pause = INTERVAL
            cluster = self._cluster()
            if cluster is None or not self._round(cluster):
                return
            del cluster

    def stop(self) -> None:
        self._stopping.set()
        if self.is_alive() and threading.current_thread() is not self:
            self.join()

    @property
    def error(self) -> str | None:
        """What does not work right now, except the archive."""
        for job in self._jobs:
            if job.error is not None and job is not self._archive:
                return f"{job.name}: {job.error}"
        return None

    @property
    def archive_error(self) -> str | None:
        return self._archive.error

    def _round(self, cluster: Cluster) -> bool:
        """Run every job that is due. Returns whether to go on."""
        for job in self._jobs:
            if self._stopping.is_set() or cluster.closed:
                return False
            if time.monotonic() < job.retry_at:
                continue
            if cluster._health.read_only and not job.always:
                continue
            try:
                job.run(cluster)
            except Exception as exc:
                if cluster.closed:
                    return False  # it was closed in the middle
                self._failed(job, exc, cluster)
            else:
                if job.error is not None:
                    logs.log(logging.INFO, "maintenance", f"{job.name} works again", job=job.name)
                job.failures, job.error = 0, None
        return True

    def _failed(self, job: _Job, exc: Exception, cluster: Cluster) -> None:
        self.failures += 1
        job.failures += 1
        wait = INTERVAL * 2 ** min(job.failures, 10)
        job.retry_at = time.monotonic() + min(wait, _LONGEST_WAIT)
        error = f"{type(exc).__name__}: {exc}"
        if error != job.error:  # once, not every time
            job.error = error
            logs.log(
                logging.ERROR,
                "maintenance",
                f"{job.name} failed: {error}",
                job=job.name,
                # Senorita's own errors say enough.
                exc_info=None if isinstance(exc, SenoritaError) else exc,
            )
        if job is not self._archive:  # that may be on another disk
            cluster._health.failed(exc)

    # --- jobs that remember something -------------------------------------------------------

    def _vacuum(self, cluster: Cluster) -> None:
        if cluster._commits != self.vacuumed_at:
            commits = cluster._commits
            if cluster._engine.vacuum_step(VACUUM_BUDGET):
                self.vacuumed_at = commits

    def _expire_records(self, cluster: Cluster) -> None:
        start = time.monotonic()
        if start < self._expiry_at:
            return
        with cluster._snapshot() as view:
            due = [
                cluster.database(db)[meta["name"]]
                for db in _catalog.list_dbs(view)
                for meta in _catalog.list_colls(view, db)
                if any(spec.ready for spec in _ttl.expiring(_indexes.specs_of(meta)))
            ]
        begin = time.monotonic()
        # Looking through a big catalog must not become most of the work.
        pause = max(_EXPIRY_PAUSE, 50 * (begin - start))
        random.shuffle(due)  # if one has too many, the others get their turn
        deleted = 0
        for coll in due:
            count = _EXPIRY_BATCH
            while count == _EXPIRY_BATCH and time.monotonic() - begin < _SECONDS:
                count = coll._delete_expired(_EXPIRY_BATCH)
                deleted += count
        if time.monotonic() - begin >= _SECONDS:
            pause = 0.0  # there is more
        self._expiry_at = start + pause
        if deleted:
            cluster._metrics.count("expired", deleted)

    def _scrub(self, cluster: Cluster) -> None:
        core, interval = cluster._core, cluster.config.scrub_interval
        if core is None or math.isinf(interval):
            return
        now = time.monotonic()
        pages = core.page_count()
        if self._scrubbed_at is None:
            # Anywhere: a program that never runs for long would otherwise
            # look at the same pages every time.
            self._scrub_page = random.randrange(pages)
        else:
            self._pages_due += pages * (now - self._scrubbed_at) / interval
        self._scrubbed_at = now
        count = min(int(self._pages_due), _SCRUB_PAGES)
        if count < 1:
            return
        self._pages_due = min(self._pages_due - count, _SCRUB_PAGES)
        checked, healed, damaged, on = core.scrub(self._scrub_page, count)
        self._scrub_page = on or 0
        metrics = cluster._metrics
        metrics.count("scrub.checked", checked)
        metrics.count("scrub.healed", len(healed))
        metrics.count("scrub.damaged", len(damaged))
        if healed:
            logs.log(
                logging.WARNING,
                "scrubbing",
                f"{len(healed)} pages were damaged on the disk, and written again from memory. "
                "Look after the disk",
                healed=healed,
            )


# --- and those that do not -----------------------------------------------------------------------


def _expire_snapshots(cluster: Cluster) -> None:
    now = time.monotonic()
    for snapshot, lease in cluster._open_snapshots():
        message = lease.tick(now, cluster.config)
        if message is not None:
            lease.expired = message
            snapshot.expire(message)


def _checkpoint(cluster: Cluster) -> None:
    core, cause = cluster._core, cluster._health.cause
    if core is None or cause not in (None, DISK_FULL):
        return
    # Once the log holds checkpoint_wal_size. Commits checkpoint only at twice
    # that, so that no request waits for a checkpoint.
    if core.checkpoint_if_due():
        return
    # If the disk is full, the log that a checkpoint deletes may be what fills it.
    age = cluster.config.checkpoint_interval if cause is None else 0.0
    if not math.isinf(age):
        core.checkpoint_if_older_than(age)


def _compact(cluster: Cluster) -> None:
    core = cluster._core
    if core is None or not core.is_compacting():
        return
    end = time.monotonic() + _SECONDS
    while not core.compact_step(COMPACT_PAGES)[0] and time.monotonic() < end:
        time.sleep(PAUSE)
