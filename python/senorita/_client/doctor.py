"""Looking at how a cluster is deployed (M5 design, section 9).

``cluster.doctor()`` returns what it found, the worst first. It changes nothing.
Run it once after deploying, and whenever something seems odd::

    for finding in cluster.doctor():
        print(finding)
"""

from __future__ import annotations

import contextlib
import ctypes
import datetime as _dt
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..errors import shown
from . import _catalog
from ._setup import leftovers
from .backup import archive_reaches, list_backups

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["Finding"]

_LEVELS = ("problem", "warning", "advice", "ok")
_MIB = 2**20
#: Missing indexes that are named.
_MOST_HINTS = 10


@dataclass(frozen=True, slots=True)
class Finding:
    """One thing that ``Cluster.doctor()`` looked at."""

    #: ``"problem"``, ``"warning"``, ``"advice"`` or ``"ok"``.
    level: str
    #: What it is about, such as ``"backups"`` or ``"disk space"``.
    topic: str
    #: What was found, and what to do about it.
    message: str

    def __str__(self) -> str:
        return f"[{self.level}] {self.topic}: {self.message}"


def examine(cluster: Cluster) -> list[Finding]:
    found = list(_look(cluster))
    return sorted(found, key=lambda f: _LEVELS.index(f.level))


def _look(cluster: Cluster) -> Iterator[Finding]:
    config = cluster.config
    core = cluster._core
    for advice in cluster._metrics.hints.advice(cluster)[:_MOST_HINTS]:
        yield Finding("advice", "indexes", advice)
    if core is None:
        yield Finding("advice", "storage", "the cluster is in memory: nothing is kept on disk")
        return
    home: Path = cluster._engine.path  # type: ignore[attr-defined]
    stats = core.stats()
    yield from _health(cluster)
    yield from _disk(cluster, home)
    yield from _place(home)
    yield from _clock(stats["last_commit_time"] / 1e6)
    yield from _encryption(cluster)
    yield from _backups(cluster, stats["history"])
    yield from _setup_file(cluster)
    free, pages = stats["free_pages"], stats["page_count"]
    if free > pages // 2 and free * stats["page_size"] > 100 * _MIB:
        size = free * stats["page_size"] // _MIB
        yield Finding(
            "advice", "file size", f"{size} MiB of the data file are unused: cluster.compact()"
        )
    if config.durability == "relaxed":
        yield Finding(
            "advice",
            "durability",
            f"relaxed: a power loss can lose the last {config.sync_interval:g} s of commits",
        )
    sync = stats["sync_times"]
    if sync["count"] >= 20:
        if sync["p50"] > 0.05:
            yield Finding(
                "warning",
                "disk",
                f"half of the syncs take over {sync['p50'] * 1000:.0f} ms, and every commit "
                "waits for one. Is the cluster on a hard disk, or does a virus scanner look at "
                "its folder?",
            )
        elif sync["p99"] < 0.00005:
            yield Finding(
                "warning",
                "disk",
                "syncs return faster than a disk can write. If it only says that it wrote "
                "(a write cache without a battery), a power loss can lose commits",
            )
    age = cluster.metrics()["snapshots"]["oldest_age"]
    if age > 600:
        yield Finding(
            "warning",
            "snapshots",
            f"a transaction or cursor is open for {age / 60:.0f} minutes: old versions pile up",
        )


def _health(cluster: Cluster) -> Iterator[Finding]:
    health = cluster.health()
    if health["read_only"]:
        yield Finding(
            "problem",
            "health",
            f"read-only ({health['cause']}): {health['reason']}. {health['advice']}",
        )
    else:
        yield Finding("ok", "health", "the cluster can be read and written")
    for what, message in (
        ("maintenance", health.get("maintenance_error")),
        ("checkpoints", health.get("checkpoint_failure")),
        ("log archive", health.get("archive_error")),
    ):
        if message is not None:
            yield Finding("problem", what, message)


def _disk(cluster: Cluster, home: Path) -> Iterator[Finding]:
    free = cluster._health.disk_free()
    if free is None:
        yield Finding("warning", "disk space", "the free space of the disk cannot be read")
        return
    size = _size_of(home)
    text = f"{free // _MIB} MiB are free, and the cluster has {size // _MIB} MiB"
    if free < max(cluster.config.min_free_space * 2, size // 2):
        yield Finding("warning", "disk space", f"{text}: get more room before it runs out")
    else:
        yield Finding("ok", "disk space", text)


def _size_of(folder: Path) -> int:
    size = 0
    for at, _, names in folder.walk():
        for name in names:
            with contextlib.suppress(OSError):  # a file of the log that has just gone
                size += (at / name).stat().st_size
    return size


def _place(home: Path) -> Iterator[Finding]:
    from .cluster import _cloud_sync_root

    cloud = _cloud_sync_root(home)
    if cloud is not None:
        yield Finding(
            "problem",
            "folder",
            f"{home} is in {cloud}, which a cloud service syncs: that can corrupt the cluster",
        )
    if _on_network(home):
        yield Finding(
            "problem",
            "folder",
            f"{home} is on a network drive, where locks and syncs cannot be relied on",
        )
    others = _others_with_access(home)
    if others is None:
        yield Finding("advice", "permissions", "who may read the folder cannot be found out")
    elif others:
        yield Finding(
            "warning",
            "permissions",
            f"{', '.join(others)} can read the folder. Only the account of the program, "
            "administrators and the system need to",
        )
    else:
        yield Finding("ok", "permissions", "no large group of users can read the folder")


def _on_network(path: Path) -> bool:
    remote = 4
    drive = os.path.splitdrive(path.resolve())[0].removeprefix("\\\\?\\")
    if not re.fullmatch("[A-Za-z]:", drive):
        return True  # \\\\server\\share
    return bool(ctypes.WinDLL("kernel32").GetDriveTypeW(drive + "\\") == remote)


#: Groups that nearly everybody is in, as Windows abbreviates them.
_EVERYBODY = {
    "WD": "everyone",
    "AU": "every user who is logged in",
    "BU": "every user of this machine",
    "BG": "guests",
    "AN": "anonymous users",
    "IU": "every user at this machine",
    "NU": "every user from the network",
}


def _others_with_access(path: Path) -> list[str] | None:
    """The large groups that may read ``path``."""
    advapi, kernel = ctypes.WinDLL("advapi32"), ctypes.WinDLL("kernel32")
    a_file, access_list, revision = 1, 4, 1
    descriptor, text = ctypes.c_void_p(), ctypes.c_void_p()
    if advapi.GetNamedSecurityInfoW(
        str(path), a_file, access_list, None, None, None, None, ctypes.byref(descriptor)
    ):
        return None
    try:
        if not advapi.ConvertSecurityDescriptorToStringSecurityDescriptorW(
            descriptor, revision, access_list, ctypes.byref(text), None
        ):
            return None
        assert text.value is not None
        rules = ctypes.wstring_at(text.value)
        kernel.LocalFree(text)
    finally:
        kernel.LocalFree(descriptor)
    # (A;<inheritance>;<rights>;<object>;<inherited object>;<who>)
    allowed = re.findall(r"\(A;[^;)]*;([^;)]*);[^;)]*;[^;)]*;([^;)]+)\)", rules)
    return sorted(
        {_EVERYBODY[who] for rights, who in allowed if who in _EVERYBODY and _reads(rights)}
    )


def _reads(rights: str) -> bool:
    """Whether access rights, as Windows writes them, include reading."""
    if rights.startswith("0x"):
        generic_read, generic_all, read_data = 0x80000000, 0x10000000, 0x1
        return bool(int(rights, 16) & (generic_read | generic_all | read_data))
    # File or generic, all or read, or just the bit that reads data.
    return not {"FA", "FR", "GA", "GR", "CC"}.isdisjoint(re.findall("..", rights))


def _clock(last_commit: float) -> Iterator[Finding]:
    ahead = last_commit - _dt.datetime.now(_dt.UTC).timestamp()
    if ahead > 60:
        yield Finding(
            "problem",
            "clock",
            f"the clock is {ahead / 60:.0f} minutes before the last commit: it was set back, or "
            "was wrong then. Records expire by it, and backups are ordered by it",
        )


def _encryption(cluster: Cluster) -> Iterator[Finding]:
    status = cluster.encryption.status()
    if not status["enabled"]:
        advice = (
            "off: whoever gets the files can read them. "
            'cluster.encryption.enable(senorita.Encryption("keyring")) turns it on'
        )
        if cluster.config.encryption == "none":  # which would refuse to open it then
            advice += ', and key_provider = "keyring" has to take the place of encryption = "none"'
        yield Finding("advice", "encryption", advice)
    elif not status["recovery_key"] and status["key_provider"] != "passphrase":
        yield Finding(
            "warning",
            "encryption",
            "there is no recovery key: cluster.encryption.create_recovery_key()",
        )
    else:
        yield Finding("ok", "encryption", f"on, with {status['cipher']}")


def _setup_file(cluster: Cluster) -> Iterator[Finding]:
    if cluster._setup is None:
        return
    for collection, spec in leftovers(cluster._setup, cluster):
        name = collection.name
        yield Finding(
            "advice",
            "indexes",
            f"the setup file no longer names the index {shown(spec.name)} of {name}, which stays. "
            "If no query needs it, it only makes changes slower: "
            f"db[{shown(name)}].drop_index({shown(spec.name)})",
        )


def _backups(cluster: Cluster, history: str) -> Iterator[Finding]:
    with cluster._snapshot() as view:
        last = _catalog.last_backup(view)
    schedule = cluster._schedule
    if schedule is None:
        advice = (
            'cluster.backup(folder) makes one. To have them made, write [backup] folder = "..." '
            "into senorita.toml, with a folder on another disk"
        )
        longest = 7.0
    else:
        advice = f"they are made every {_duration(cluster.config.backup_every)}"
        longest = 2 * cluster.config.backup_every / 86400
        yield from _place_of_backups(cluster, schedule.folder)
        if schedule.error is not None:
            yield Finding("problem", "backups", f"the last one could not be made: {schedule.error}")
    if last is None:
        if schedule is None or schedule.error is None:
            yield Finding("warning", "backups", f"there was never a backup: {advice}")
    else:
        time: _dt.datetime = last["time"]
        days = (_dt.datetime.now(_dt.UTC) - time).total_seconds() / 86400
        if days > longest:
            yield Finding(
                "warning", "backups", f"the last one is {_duration(days * 86400)} old: {advice}"
            )
        else:
            yield Finding("ok", "backups", f"the last one is from {time:%Y-%m-%d %H:%M} UTC")
    yield from _archive(cluster, history, last)


def _duration(seconds: float) -> str:
    for size, name in ((86400, "days"), (3600, "hours"), (60, "minutes")):
        if seconds >= 2 * size or (seconds >= size and seconds % size == 0):
            count = round(seconds / size)
            return f"{count} {name}" if count > 1 else name[:-1]
    return f"{seconds:.0f} seconds"


def _place_of_backups(cluster: Cluster, folder: Path) -> Iterator[Finding]:
    home: Path = cluster._engine.path  # type: ignore[attr-defined]
    try:
        if home.stat().st_dev == folder.stat().st_dev:
            yield Finding(
                "warning",
                "backups",
                f"{folder} is on the same disk as the database: if it breaks, both are lost",
            )
        history = cluster._core.stats()["history"]  # type: ignore[union-attr]
        found = list_backups(folder)
    except OSError:
        return  # it is not there, and the schedule says so
    ours = [backup.created for backup in found if backup.history == history]
    if ours and any(b.history != history and b.created > min(ours) for b in found):
        yield Finding(
            "advice",
            "backups",
            f"another database has its backups in {folder}, too. To restore the newest one of "
            "this database, you would have to know which it is: give each a folder of its own",
        )


def _archive(cluster: Cluster, history: str, last: dict[str, Any] | None) -> Iterator[Finding]:
    folder = cluster.config.wal_archive
    if folder is None:
        yield Finding(
            "advice",
            "log archive",
            "off: if the disk breaks, all that was written since the last backup is lost. Set "
            "[backup] wal_archive to a folder on another disk",
        )
        return
    core = cluster._core
    behind = None if core is None else core.archive_behind()
    upto = None if core is None else core.archive_upto()
    if behind is None or upto is None:
        return  # it did not start, and the health says why
    if behind > 64 * _MIB:
        yield Finding("warning", "log archive", f"{behind // _MIB} MiB of log are not archived yet")
    if last is None:
        return
    try:
        whole = last["history"] == history and archive_reaches(
            Path(folder) / history, last["to"], upto
        )
    except OSError as exc:
        yield Finding("problem", "log archive", f"it cannot be read: {exc}")
        return
    if whole:
        yield Finding("ok", "log archive", "it goes on from the last backup without a gap")
    else:
        yield Finding(
            "warning",
            "log archive",
            "some log since the last backup is missing in it, so that backup cannot be brought up "
            "to now: take a new one",
        )
