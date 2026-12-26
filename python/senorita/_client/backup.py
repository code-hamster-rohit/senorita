"""Backups: taking, listing, verifying, pruning and restoring them (M5 design,
section 4).

::

    cluster.backup("D:/backups/monday")                         # full
    cluster.backup("D:/backups/monday-noon", incremental=True)  # what changed since

    senorita.restore("D:/backups/monday-noon", "D:/data/shop")
    senorita.restore("D:/backups", "D:/data/shop", archive="D:/archive",
                     until="2026-12-20T10:15:00+05:30")

The engine copies pages and log while the cluster is in use. This module knows
what belongs together: every backup is a folder with a manifest, written last,
and an incremental one names the backup it builds on by its id. All of a chain
must be in the same parent folder.
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import hashlib
import json
import logging
import math
import os
import re
import shutil
import socket
import tempfile
import time
import uuid
import warnings
from collections.abc import Callable, Container, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import _core
from .. import _logs as logs
from .._config import Config, parse_duration
from .._files import patiently
from ..errors import (
    ConfigurationError,
    CorruptionError,
    IncompatibleFormatError,
    InvalidOperation,
    SenoritaError,
    ValidationError,
)
from ..storage import Snapshot, WriteBatch
from . import _catalog
from .encryption import Encryption, opens_with

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = [
    "BackupInfo",
    "RestoreResult",
    "list_backups",
    "prune_backups",
    "restore",
    "verify_backup",
]

MANIFEST = "BACKUP.json"
INCOMPLETE = "BACKUP.incomplete"
SETTINGS = "senorita.toml"
_FORMAT = 1
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_dt.UTC)
_MICROSECOND = _dt.timedelta(microseconds=1)
#: What a backup consists of, by the part of the name before the first dot.
_PARTS = ("data", "pages", "KEYS", "senorita", "BACKUP")
#: A name in a manifest, or a part of one: nothing that leads out of the folder.
_NAME = re.compile(r"(?!\.+$)[\w.-]+", re.ASCII)
#: The last commit that there can be.
_LAST_TS = 2**63 - 1
#: How often a full backup is made in place of an incremental one.
FULL_EVERY = "7d"
#: How many days, weeks and months are remembered, if nobody says how many.
_DAILY, _WEEKLY, _MONTHLY = 7, 4, 12

StrPath = str | os.PathLike[str]
Until = _dt.datetime | str | int | None


@dataclass(frozen=True, slots=True)
class BackupInfo:
    """One backup, as its manifest describes it."""

    #: Its folder.
    path: Path
    #: Its id, by which others name it.
    id: str
    #: ``"full"`` or ``"incremental"``.
    kind: str
    #: When it was finished.
    created: _dt.datetime
    #: The id of the backup that an incremental one builds on.
    base: str | None
    #: The time of the last commit in it: the state that it holds.
    last_commit: _dt.datetime | None
    #: The number of that commit.
    last_ts: int
    #: Whether it is encrypted, as its cluster was.
    encrypted: bool
    #: The size of its files, in bytes.
    size: int
    #: Which cluster it is from. A restored cluster starts a history of its own.
    history: str
    #: It holds a part of the log. Where that starts, as a position in the whole
    #: log, in bytes.
    log_from: int
    #: Where that part ends. An archive goes on from there.
    log_to: int
    #: Its files: for each, the size and the SHA-256 checksum.
    files: dict[str, dict[str, Any]]
    #: The cluster's page size, in bytes.
    page_size: int


@dataclass(frozen=True, slots=True)
class RestoreResult:
    """What :func:`restore` made."""

    #: The new cluster.
    path: Path
    #: The backups it was made from, the full one first.
    backups: list[Path]
    #: The time of the last commit in it: the state that it holds.
    last_commit: _dt.datetime | None
    #: The number of that commit.
    last_ts: int
    #: ``False``: the log ended before ``until``. If something was committed
    #: between ``last_commit`` and then, it is missing.
    reached: bool


def _time(micros: int) -> _dt.datetime | None:
    return _EPOCH + micros * _MICROSECOND if micros else None


# --- manifests ------------------------------------------------------------------------------


def _read(path: Path) -> BackupInfo:
    """The backup in the folder ``path``."""
    try:
        # Another thread may be putting it in its place right now.
        data = json.loads(patiently(lambda: (path / MANIFEST).read_text(encoding="utf-8")))
        version = data["format"]
        if type(version) is not int:
            raise ValueError("the format is not a number")
        if version != _FORMAT:
            age = "a newer" if version > _FORMAT else "another"
            raise IncompatibleFormatError(
                f"the backup in {path} was made by {age} Senorita (backup format {version}; "
                f"this build reads format {_FORMAT})"
            )
        return _described(path, data)
    except FileNotFoundError:
        what = "is not complete" if (path / INCOMPLETE).exists() else "is not a backup"
        raise ConfigurationError(f"{path} {what}: it has no {MANIFEST}") from None
    # RecursionError: JSON nested too deeply for the parser (M7 design, step 6).
    except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as exc:
        raise CorruptionError(f"the manifest of the backup in {path} is damaged") from exc


def _described(path: Path, data: dict[str, Any]) -> BackupInfo:
    """What a manifest says. Everybody relies on it, and opens the files that it names,
    so this raises if a value is not of its kind."""

    def get[V](key: str, kind: type[V], fits: Callable[[V], object] = lambda value: True) -> V:
        value = data[key]
        if type(value) is not kind or not fits(value):
            raise ValueError(f"{key} is something else")
        return value

    def number(key: str) -> int:
        return get(key, int, lambda value: value >= 0)

    files = get("files", dict)
    for name, file in files.items():
        if not all(map(_NAME.fullmatch, name.split("/"))):
            raise ValueError("a file is somewhere else")
        size, digest = file["size"], file["sha256"]
        if type(size) is not int or size < 0 or type(digest) is not str:
            raise ValueError("a file has no size or checksum")
    base = None if data["base"] is None else get("base", str)
    created = _dt.datetime.fromisoformat(get("created", str))
    if created.tzinfo is None or not 1970 <= created.year < 9999:
        raise ValueError("created is no moment")
    return BackupInfo(
        path=path,
        id=get("id", str),
        kind=get("kind", str, lambda kind: kind == ("full" if base is None else "incremental")),
        created=created,
        base=base,
        last_commit=_time(number("last_time")),
        last_ts=number("last_ts"),
        encrypted=get("encrypted", bool),
        size=sum(file["size"] for file in files.values()),
        history=get("history", str, _NAME.fullmatch),
        log_from=number("from"),
        log_to=number("to"),
        files=files,
        page_size=number("page_size"),
    )


def list_backups(folder: StrPath) -> list[BackupInfo]:
    """The complete backups in ``folder``, the oldest first. One whose manifest
    cannot be read is left out, with a warning in the log."""
    root = Path(folder).absolute()
    if not root.is_dir():
        return []
    found = []
    for path in root.iterdir():
        if (path / MANIFEST).is_file():
            try:
                found.append(_read(path))
            except SenoritaError as exc:
                logs.log(logging.WARNING, "backup", str(exc), path=str(path))
    return sorted(found, key=lambda b: (b.created, b.log_to))


def _chain(backup: BackupInfo) -> list[BackupInfo]:
    """The backups that ``backup`` builds on, the full one first, and itself."""
    chain = [backup]
    siblings: dict[str, BackupInfo] | None = None
    while chain[0].base is not None:
        if siblings is None:
            siblings = {b.id: b for b in list_backups(backup.path.parent)}
        base = siblings.get(chain[0].base)
        if base is None:
            raise ConfigurationError(
                f"the backup in {chain[0].path} builds on one that is missing from "
                f"{backup.path.parent}"
            )
        if base in chain:
            raise CorruptionError(
                f"the backup in {base.path} is damaged: its manifest says that it builds on itself"
            )
        if (base.history, base.page_size) != (chain[0].history, chain[0].page_size):
            raise CorruptionError(
                f"the manifest of the backup in {chain[0].path} or of {base.path}, which it "
                "builds on, is damaged: they name different clusters or page sizes"
            )
        chain.insert(0, base)
    return chain


# --- taking one --------------------------------------------------------------------------------


def back_up(
    cluster: Cluster,
    target: StrPath,
    *,
    incremental: bool,
    full_every: float | str | None,
    encryption: Encryption | None,
) -> BackupInfo:
    """``Cluster.backup()``."""
    core = cluster._core
    if core is None:
        raise InvalidOperation(
            "a cluster in memory has no files to back up: use export_ndjson() instead"
        )
    if encryption is not None:
        if not isinstance(encryption, Encryption):
            raise ConfigurationError(
                "encryption must be a senorita.Encryption. Without one, the backup is encrypted if "
                "the cluster is, and opens as the cluster does"
            )
        if encryption.recovery_key is not None:
            raise ConfigurationError("recovery_key only opens a cluster, also a restored one")
    path = Path(target).absolute()
    home: Path = cluster._engine.path.absolute()  # type: ignore[attr-defined]
    if path.resolve().is_relative_to(home.resolve()):
        raise ConfigurationError("a backup must not be inside the cluster's own folder")
    base = None
    if incremental:
        limit = None if full_every is None else parse_duration(full_every)
        base = _newest_base(cluster, core, path.parent, limit)
    key = None if encryption is None else (encryption.key_provider, encryption._secret())
    made = not path.exists()
    if made:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.mkdir(0o700)
    else:
        _clear(path)  # what an attempt that was interrupted left
    try:
        facts = core.backup(path, None if base is None else base.log_from, key)
        settings = home / SETTINGS
        if settings.is_file():
            _copy(settings, path / SETTINGS)
            facts["files"][SETTINGS] = _describe(path / SETTINGS)
        manifest = {
            "format": _FORMAT,
            "id": str(uuid.uuid4()),
            "kind": "full" if base is None else "incremental",
            "created": _dt.datetime.now(_dt.UTC).isoformat(),
            "base": None if base is None else base.id,
            **facts,
        }
        _write_manifest(path, manifest)
    except BaseException:
        _clear(path)
        if made:  # a schedule that fails would leave an empty folder every time
            with contextlib.suppress(OSError):
                path.rmdir()
        raise
    info = _read(path)
    _remember(cluster, info)
    logs.log(
        logging.INFO,
        "backup",
        f"{info.kind} backup of {info.size} bytes in {path}",
        path=str(path),
        kind=info.kind,
        bytes=info.size,
        pages=facts["pages"],
    )
    return info


def _clear(path: Path) -> None:
    """Delete the files of a backup in ``path`` that was never completed."""
    marker = path / INCOMPLETE
    if not marker.exists() or (path / MANIFEST).exists():
        return
    shutil.rmtree(path / "wal", ignore_errors=True)
    for entry in path.iterdir():
        if entry != marker and entry.is_file() and entry.name.partition(".")[0] in _PARTS:
            entry.unlink(missing_ok=True)
    marker.unlink(missing_ok=True)  # last, in case this is interrupted, too


def _remember(cluster: Cluster, info: BackupInfo) -> None:
    """Note in the cluster that it took this backup.

    An incremental backup builds only on one that is noted. If somebody puts
    back an older copy of the cluster's files, the backups taken since are not
    from its past any more, although they look like it.
    """

    def op(view: Snapshot, batch: WriteBatch) -> None:
        _catalog.put_backup(view, batch, info.id, info.created, info.history, info.log_to)

    try:
        cluster._auto._write(op)
    except SenoritaError as exc:  # read-only, for example. The backup is good
        logs.log(
            logging.WARNING,
            "backup",
            f"the cluster could not note the backup in {info.path}, so no incremental one will "
            f"build on it: {exc}",
        )


def _newest_base(
    cluster: Cluster, core: _core.BTreeEngine, folder: Path, max_age: float | None
) -> BackupInfo | None:
    """The newest backup in ``folder`` that an incremental one can build on."""
    with cluster._snapshot() as view:
        last = _catalog.last_backup(view)
    known = set() if last is None else set(last["ids"])
    history = core.stats()["history"]
    ours = [b for b in list_backups(folder) if b.id in known and b.history == history]
    for backup in sorted(ours, key=lambda b: b.log_to, reverse=True):
        try:
            chain = _chain(backup)
        except SenoritaError:
            continue  # a part is missing, or its manifest is damaged
        lost = _lost_file(chain)
        if lost is not None:
            logs.log(
                logging.WARNING,
                "backup",
                f"no backup will build on the one in {backup.path} any more: {lost} is not there, "
                "or not as long as it was",
                path=str(backup.path),
            )
            continue
        age = (_dt.datetime.now(_dt.UTC) - chain[0].created).total_seconds()
        return backup if max_age is None or age < max_age else None
    return None


#: Where a backup has its pages: a full one, and an incremental one.
_PAGES = frozenset({"data.sdb", "pages.sdb"})


def _lost_file(chain: Iterable[BackupInfo], names: Container[str] | None = None) -> Path | None:
    """A file (one of ``names``, if given) that is not as long as its manifest says.
    This takes no time: only ``verify_backup()`` reads the files."""
    for backup in chain:
        for name, expected in backup.files.items():
            if names is not None and name not in names:
                continue
            try:
                size = (backup.path / name).stat().st_size
            except OSError:
                size = None
            if size != expected["size"]:
                return backup.path / name
    return None


def _describe(path: Path) -> dict[str, Any]:
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256")
    return {"size": path.stat().st_size, "sha256": digest.hexdigest()}


def _copy(source: Path, target: Path) -> None:
    """Copy a small file, and see that it is on the disk."""
    with target.open("wb") as file:
        file.write(source.read_bytes())
        file.flush()
        os.fsync(file.fileno())


def _write_manifest(path: Path, manifest: dict[str, Any]) -> None:
    """Last of all, and at once: with it, the backup is complete."""
    partial = path / f"{MANIFEST}.partial"
    with partial.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, indent=2)
        file.flush()
        os.fsync(file.fileno())
    patiently(lambda: os.replace(partial, path / MANIFEST))
    patiently(lambda: (path / INCOMPLETE).unlink(missing_ok=True))


# --- verifying ------------------------------------------------------------------------------------


def verify_backup(
    backup: StrPath, *, drill: bool = False, encryption: Encryption | str | None = None
) -> BackupInfo:
    """Compare every file of a backup, and of those it builds on, with their
    manifests. Raises ``CorruptionError`` if something is wrong.

    ``drill=True`` also restores it into a temporary folder and checks every
    tree and index there. That needs ``encryption`` if the backup is encrypted,
    and as much space as the cluster.
    """
    info = _read(Path(backup).absolute())
    for part in _chain(info):
        for name, expected in part.files.items():
            path = part.path / name
            if not path.is_file():
                raise CorruptionError(f"the backup in {part.path} lost its file {name}")
            if _describe(path) != expected:
                raise CorruptionError(f"the file {name} of the backup in {part.path} is damaged")
    if drill:
        with tempfile.TemporaryDirectory(prefix="senorita-drill-") as folder:
            restore(info.path, Path(folder) / "cluster", encryption=encryption)
    return info


# --- restoring ------------------------------------------------------------------------------------


def _moment(until: Until) -> tuple[str, int] | None:
    """``until`` for the engine: ("time", microseconds) or ("ts", number)."""
    if until is None:
        return None
    if isinstance(until, int) and not isinstance(until, bool):
        return "ts", min(max(until, 0), _LAST_TS)
    if isinstance(until, str):
        try:
            until = _dt.datetime.fromisoformat(until)
        except ValueError:
            raise ValidationError(
                "until must be a time such as '2026-12-20T10:15:00+05:30'"
            ) from None
    if not isinstance(until, _dt.datetime):
        raise ValidationError("until must be a datetime, an ISO 8601 text or a commit timestamp")
    if until.tzinfo is None:
        raise ValidationError("until needs a time zone: '2026-12-20T10:15:00+05:30', or '...Z'")
    return "time", max((until - _EPOCH) // _MICROSECOND, 0)


def _choose(path: Path, moment: tuple[str, int] | None) -> BackupInfo:
    """``path`` is a backup, or a folder of them: then the newest one that is
    not newer than ``moment``."""
    if (path / MANIFEST).exists() or (path / INCOMPLETE).exists():
        return _read(path)
    backups = list_backups(path)
    if not backups:
        raise ConfigurationError(f"there is no backup in {path}")

    def fits(backup: BackupInfo) -> bool:
        if moment is None:
            return True
        kind, value = moment
        if kind == "ts":
            return backup.last_ts <= value
        return backup.last_commit is None or backup.last_commit <= _EPOCH + value * _MICROSECOND

    fitting = [backup for backup in backups if fits(backup)]
    if not fitting:
        raise ConfigurationError(
            f"every backup in {path} is newer than the moment to go back to; the oldest one is "
            f"from {backups[0].created:%Y-%m-%d %H:%M:%S} UTC"
        )
    return fitting[-1]


def restore(
    backup: StrPath,
    target: StrPath,
    *,
    until: Until = None,
    archive: StrPath | None = None,
    encryption: Encryption | str | None = None,
    check: bool = True,
) -> RestoreResult:
    """Make the cluster that ``backup`` holds in ``target``, an empty or missing
    folder. The backup stays as it is.

    ``backup`` is one backup, or a folder of them: then the newest one is used,
    or with ``until`` the newest one from before. The backups that it builds on
    are found next to it.

    ``archive`` is the cluster's ``wal_archive``: with it, everything after the
    backup is restored too, up to ``until`` (a ``datetime`` with a time zone, an
    ISO 8601 text, or a commit timestamp). If the log ends before that, the
    result is as new as possible, and its ``reached`` is ``False``.

    ``encryption`` opens an encrypted backup, and the restored cluster from then
    on. ``check`` verifies the result before this returns.
    """
    encryption = opens_with(encryption)
    moment = _moment(until)
    info = _choose(Path(backup).absolute(), moment)
    chain = _chain(info)
    if info.encrypted and encryption is None:
        raise ConfigurationError(
            "the backup is encrypted: pass encryption=senorita.Encryption(...)"
        )
    # Known at once, and not after hours of copying. The rest has a substitute, or
    # the engine finds out: the settings, one of two key files, the log.
    lost = _lost_file(chain, _PAGES)
    if lost is not None:
        raise CorruptionError(f"{lost} is not there, or not as long as it was")
    log = None
    if archive is not None:
        log = Path(archive).absolute() / info.history
        if not log.is_dir():
            raise ConfigurationError(f"{archive} has no log of the cluster that was backed up")
    path = Path(target).absolute()
    if path.exists() and (not path.is_dir() or any(path.iterdir())):
        raise ConfigurationError(f"{path} exists and is not an empty folder")
    settings = _settings_of(info)
    made = not path.exists()
    if made:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.mkdir(0o700)
    try:
        last_ts, last_time, reached = _core.restore(
            [part.path for part in chain],
            path,
            end=info.log_to,
            archive=log,
            until=moment,
            encryption=None if encryption is None or not info.encrypted else encryption._raw(),
        )
        if settings is not None:
            _copy(settings, path / SETTINGS)
        if check:
            _check(path, encryption if info.encrypted else None)
    except BaseException:
        # A half-restored cluster must not be taken for a good one.
        for entry in list(path.iterdir()):
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink(missing_ok=True)
        if made:
            shutil.rmtree(path, ignore_errors=True)
        raise
    parts = [part.path for part in chain]
    result = RestoreResult(path, parts, _time(last_time), last_ts, reached)
    logs.log(logging.INFO, "restore", f"restored {info.path} to {path}", path=str(path))
    if not reached:
        logs.log(
            logging.WARNING,
            "restore",
            f"the log ends before the moment to go back to: the last commit is from "
            f"{result.last_commit}. If there were later ones, they are missing",
        )
    return result


def _settings_of(backup: BackupInfo) -> Path | None:
    """The settings file that a cluster made from ``backup`` gets."""
    path, expected = backup.path / SETTINGS, backup.files.get(SETTINGS)
    if path.is_file():
        # One that is not in the manifest was put there by somebody, for this.
        if expected is not None and _describe(path) != expected:
            raise CorruptionError(
                f"{path} is damaged. That says nothing about the data: delete the file to "
                "restore without it, and write the settings of the new cluster again"
            )
        return path
    if expected is not None:
        logs.log(
            logging.WARNING,
            "restore",
            f"the backup in {backup.path} lost its {SETTINGS}, so the new cluster has none: write "
            "its settings again",
            path=str(backup.path),
        )
    return None


def _check(path: Path, encryption: Encryption | None) -> None:
    """Open the restored cluster once and look at all of it."""
    from dataclasses import replace

    from .cluster import open_cluster

    if encryption is not None:
        encryption = replace(encryption, recovery_key=None)  # it did its work
    config = Config(encryption="none" if encryption is None else "auto")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cluster = open_cluster(path, config=config, encryption=encryption)
    with cluster:
        cluster.check(deep=True)


# --- pruning --------------------------------------------------------------------------------------


def prune_backups(
    folder: StrPath,
    *,
    daily: int = _DAILY,
    weekly: int = _WEEKLY,
    monthly: int = _MONTHLY,
    archive: StrPath | None = None,
    dry_run: bool = False,
) -> list[Path]:
    """Delete old backups in ``folder``. Returns the folders that went, or with
    ``dry_run`` those that would.

    Of the last ``daily`` days, ``weekly`` weeks and ``monthly`` months that have
    backups, the newest one is kept, and so is everything that those build on.
    The newest backup always stays. Backups that were never completed go once
    they are a day old.

    ``archive`` is the cluster's ``wal_archive``: what is older than the oldest
    backup left goes there, too.
    """
    for name, value in (("daily", daily), ("weekly", weekly), ("monthly", monthly)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValidationError(f"{name} must be a non-negative int")
    counts = (daily, weekly, monthly)
    return _prune(Path(folder), lambda backups: _to_keep(backups, *counts), archive, dry_run)


def prune(folder: Path, keep: float | None, archive: str | None) -> list[Path]:
    """What follows a backup that a cluster made by itself: delete those that are
    older than ``keep`` seconds. ``None``: keep all of the last day, and what
    ``prune_backups()`` keeps.

    The archive then reaches as far back as there is a backup for every day, not
    as far as the oldest one: a year of log can be much more than all backups."""
    now = _dt.datetime.now(_dt.UTC)
    if keep is None:
        counts, every, archived = (_DAILY, _WEEKLY, _MONTHLY), 86400.0, _DAILY * 86400.0
    elif math.isinf(keep):
        return []
    else:
        counts, every, archived = (0, 0, 0), keep, keep

    def since(seconds: float) -> _dt.datetime:
        try:
            return now - _dt.timedelta(seconds=seconds)
        except OverflowError:  # since before there were calendars
            return _dt.datetime.min.replace(tzinfo=_dt.UTC)

    return _prune(
        folder,
        lambda backups: _to_keep(backups, *counts, since=since(every)),
        archive,
        archive_from=since(archived),
    )


def _prune(
    root: Path,
    choose: Callable[[list[BackupInfo]], set[str]],
    archive: StrPath | None,
    dry_run: bool = False,
    archive_from: _dt.datetime | None = None,
) -> list[Path]:
    """Delete all backups but those whose ids ``choose`` gives, and what the archive
    has from before the oldest one left. ``archive_from``: before the oldest one left
    from since then."""
    gone: list[Path] = []
    by_history: dict[str, list[BackupInfo]] = {}
    for backup in list_backups(root):
        by_history.setdefault(backup.history, []).append(backup)
    for history, backups in by_history.items():
        keep = choose(backups)
        gone += [b.path for b in reversed(backups) if b.id not in keep]
        left = [b for b in backups if b.id in keep]
        if archive is not None and left:
            recent = [b for b in left if archive_from is None or b.created >= archive_from]
            oldest = min(b.log_from for b in recent or left[-1:])
            gone += _old_segments(Path(archive) / history, oldest)
    if root.is_dir():
        gone += [path for path in root.iterdir() if _is_given_up(path)]
    if not dry_run:
        _delete(gone)
    return gone


def _is_given_up(path: Path) -> bool:
    """Whether ``path`` is what a day ago was left of a backup."""
    try:
        since = (path / INCOMPLETE).stat().st_mtime
    except OSError:  # it is something else, or it was completed just now
        return False
    return not (path / MANIFEST).exists() and since < time.time() - 86400


def _delete(paths: list[Path]) -> None:
    """Delete backups and log files. If one cannot go, the others do, and it is tried
    again the next time."""
    failed: list[OSError] = []
    for path in paths:
        try:
            if path.is_dir():
                _delete_backup(path)
            else:
                path.unlink(missing_ok=True)
        except OSError as exc:
            failed.append(exc)
    if len(failed) < len(paths):
        count = len(paths) - len(failed)
        logs.log(logging.INFO, "prune", f"deleted {count} old backups and log files")
    if failed:
        raise failed[0]


def _delete_backup(folder: Path) -> None:
    """If this is interrupted, or somebody reads one of the files, half a backup must
    not look whole, and the rest of it must be known for what it is."""
    marker = folder / INCOMPLETE
    with contextlib.suppress(FileNotFoundError):
        patiently(lambda: os.replace(folder / MANIFEST, marker))
    for entry in folder.iterdir():
        if entry.is_dir():
            shutil.rmtree(entry)
        elif entry != marker:
            entry.unlink()
    marker.unlink(missing_ok=True)
    folder.rmdir()


def _to_keep(
    backups: Iterable[BackupInfo],
    daily: int,
    weekly: int,
    monthly: int,
    since: _dt.datetime | None = None,
) -> set[str]:
    """The ids of the backups to keep; ``backups`` come oldest first. All of them
    ``since`` then stay."""
    newest_first = list(reversed(list(backups)))
    by_id = {b.id: b for b in newest_first}
    periods: list[tuple[int, Callable[[_dt.datetime], Any]]] = [
        (daily, lambda t: t.date()),
        (weekly, lambda t: t.isocalendar()[:2]),
        (monthly, lambda t: (t.year, t.month)),
    ]
    keep = {newest_first[0].id}
    if since is not None:
        keep.update(b.id for b in newest_first if b.created >= since)
    for count, period in periods:
        seen: set[Any] = set()
        for backup in newest_first:
            when = period(backup.created.astimezone())  # days as people here see them
            if when not in seen and len(seen) < count:
                seen.add(when)
                keep.add(backup.id)
    for id in list(keep):
        base = by_id[id].base
        while base in by_id and base not in keep:  # what is in it has a turn of its own
            keep.add(base)
            base = by_id[base].base
    return keep


_SEGMENT_HEADER = 32


def _segment(path: Path) -> tuple[int, int] | None:
    """Where the log in a segment of an archive starts and ends."""
    try:
        with patiently(lambda: path.open("rb")) as file:
            head = file.read(_SEGMENT_HEADER)
            size = os.fstat(file.fileno()).st_size
    except FileNotFoundError:  # somebody has just deleted it, with the old backups
        return None
    if len(head) < _SEGMENT_HEADER:
        return None
    start = int.from_bytes(head[24:32], "little")
    return start, start + size - _SEGMENT_HEADER


def _old_segments(folder: Path, oldest: int) -> list[Path]:
    """The segments in an archive that end before the log position ``oldest``."""
    old = []
    for path in sorted(folder.glob("*.wal")):
        segment = _segment(path)
        if segment is None or segment[1] > oldest:
            break
        old.append(path)
    return old


def archive_reaches(folder: Path, position: int, upto: int | None = None) -> bool:
    """Whether the archive in ``folder`` has all the log after ``position``,
    so that a backup that ends there can be brought further forward.

    ``upto`` is where the log that the archive does not have yet begins, if
    the cluster archives now: it keeps that log until it is in the archive. So
    what lies after it counts as there, and what lies before must reach it.
    """
    if upto is not None and position >= upto:
        return True
    follows = upto
    for path in sorted(folder.glob("*.wal"), reverse=True):
        segment = _segment(path)
        if segment is None:
            continue
        start, end = segment
        if follows is not None and end < follows:
            return False  # something is missing in between
        if start <= position:
            return True
        follows = start
    return False


def owner() -> str:
    """How this process signs the lock of a cluster."""
    return f"pid {os.getpid()} on {socket.gethostname()}"
