"""Configuration (readme, "Configuration").

Precedence, highest first: arguments in code, environment variables
(``SENORITA_<SECTION>__<KEY>``), ``senorita.toml``, defaults.

The file may also say where a program's database is and what its collections need
(``SETUP_SECTIONS``): ``_client/_setup.py`` reads that.
"""

from __future__ import annotations

import contextlib
import math
import os
import re
import tomllib
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, fields, replace
from pathlib import Path
from typing import Any, Literal

from .errors import ConfigurationError, ValidationError

__all__ = [
    "SECTIONS",
    "SETUP_SECTIONS",
    "Config",
    "errors_in",
    "folder_at",
    "parse_duration",
    "parse_size",
    "read_toml",
    "similar",
]

#: Sections of ``senorita.toml`` that are no settings of a cluster.
SETUP_SECTIONS = ("database", "collections")
#: What an environment variable can say of them.
SETUP_NAMES = {("database", "folder"), ("database", "name"), ("database", "create")}

#: For ``warnings.warn(skip_file_prefixes=...)``: a warning names the line of the
#: program that led to it, however deep inside the package it comes from.
PACKAGE = (str(Path(__file__).parent),)
#: "auto" picks "memory" without a path and "btree" with one.
ENGINES = ("auto", "memory", "btree")
_SIZE_FIELDS = (
    "max_record_size",
    "page_size",
    "cache_size",
    "wal_segment_size",
    "checkpoint_wal_size",
    "max_write_set",
    "sort_memory_limit",
    "min_free_space",
)
_DURATION_FIELDS = (
    "max_txn_duration",
    "cursor_idle_timeout",
    "sync_interval",
    "query_timeout",
    "checkpoint_interval",
    "scrub_interval",
    "slow_query_threshold",
    "backup_every",
)
#: Durations that may be missing.
_OPTIONAL_DURATIONS = ("backup_keep",)
_COUNT_FIELDS = (
    "max_nesting_depth",
    "max_concurrent_ops",
    "max_in_values",
    "max_regex_length",
)
#: A shorter one is a mistake: ``every = 1`` is one second.
_SHORTEST_PAUSE = 60.0
_POSITIVE_FIELDS = (
    "checkpoint_wal_size",
    "max_write_set",
    "max_record_size",
    "max_concurrent_ops",
    "sort_memory_limit",
    "max_in_values",
    "max_regex_length",
)
_DURABILITY_MODES = ("group", "relaxed")
_LONGEST_SYNC_INTERVAL = 1e9
#: A relative one in a file starts at the folder of the file.
_PATH_FIELDS = ("wal_archive", "backup_folder")
CIPHERS = ("aes-256-gcm", "xchacha20-poly1305")
KEY_PROVIDERS = ("keyring", "passphrase", "env")
_NAIVE_POLICIES = ("reject", "utc")
_MAX_DEPTH_CAP = 500  # keeps recursive encoders well inside Python's recursion limit

# At most 30 digits: no size has more, and Python refuses to read an int of
# thousands of them with a ValueError (M7 design, step 6).
_SIZE_RE = re.compile(r"\s*(\d{1,30})\s*([KMGT]i?B|B)?\s*", re.IGNORECASE)
_UNITS = {
    "b": 1,
    "kb": 10**3,
    "mb": 10**6,
    "gb": 10**9,
    "tb": 10**12,
    "kib": 2**10,
    "mib": 2**20,
    "gib": 2**30,
    "tib": 2**40,
}
#: The engine counts bytes with 64 bits.
_LARGEST_SIZE = 2**63 - 1


def parse_size(value: int | str) -> int:
    """Parse ``16MiB``, ``512KB``, ``1024`` or an int into a byte count."""
    if isinstance(value, int) and not isinstance(value, bool):
        size = value
    elif isinstance(value, str) and (match := _SIZE_RE.fullmatch(value)):
        number, unit = match.groups()
        size = int(number) * _UNITS[(unit or "B").lower()]
    else:
        raise ConfigurationError(f"invalid size {value!r}; use e.g. 16MiB, 512KB or 1024")
    if size < 0:
        raise ConfigurationError("a size must not be negative")
    if size > _LARGEST_SIZE:
        raise ConfigurationError("the size is too large")
    return size


_DURATION_RE = re.compile(r"\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)?\s*", re.IGNORECASE)
_SECONDS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(value: float | str) -> float:
    """Parse ``60s``, ``5m``, ``500ms``, ``1h``, ``7d``, ``inf`` or a number of seconds."""
    if isinstance(value, bool):
        raise ConfigurationError(f"invalid duration {value!r}")
    if isinstance(value, (int, float)):
        try:
            seconds = float(value)
        except OverflowError:  # an int of hundreds of digits (M7 design, step 6)
            raise ConfigurationError("invalid duration: the number is too large") from None
    elif isinstance(value, str) and (match := _DURATION_RE.fullmatch(value)):
        number, unit = match.groups()
        seconds = float(number) * _SECONDS[(unit or "s").lower()]
    elif isinstance(value, str) and value.strip().lower() == "inf":
        seconds = math.inf
    else:
        raise ConfigurationError(f"invalid duration {value!r}; use e.g. 60s, 5m or 500ms")
    if not seconds > 0:  # also refuses NaN
        raise ConfigurationError(f"duration must be positive: {value!r}")
    return seconds


def _parse_int(value: Any) -> int:
    if not isinstance(value, bool):
        with contextlib.suppress(TypeError, ValueError, OverflowError):  # inf: the last one
            number = int(value)
            if isinstance(value, str) or number == value:  # not 2.5
                return number
    raise ConfigurationError(f"expected an integer, got {value!r}")


def _parse_bool(value: Any) -> bool:
    """``true`` or ``false``, also as text (environment variables). Anything
    else is an error: a mistyped security setting must not be guessed."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and (text := value.strip().lower()) in ("true", "false"):
        return text == "true"
    raise ConfigurationError(f"expected true or false, got {value!r}")


def _parse_str(value: Any) -> str:
    if not isinstance(value, str):
        raise ConfigurationError(f"expected a string, got {value!r}")
    return value


def _parse_path(value: Any) -> str | None:
    return _parse_str(value) or None  # an empty text switches it off


def folder_at(text: str, beside: Path | None = None) -> str:
    """The absolute path of what a setting names. ``~`` is the user's own folder, and
    a relative path begins in the folder ``beside``, or in the working directory."""
    try:
        path = Path(text).expanduser()
    except RuntimeError:  # a service may run without one
        raise ConfigurationError(
            f"{text} begins with ~, but this program runs without a home folder"
        ) from None
    return str((Path() if beside is None else beside).absolute() / path)


@contextlib.contextmanager
def errors_in(where: str) -> Iterator[None]:
    """Errors name the place that they come from, such as a line in a file."""
    try:
        yield
    except (ConfigurationError, ValidationError) as error:
        raise ConfigurationError(f"{where}: {error}") from None


def similar(name: str, known: Iterable[str], cutoff: float = 0.8) -> str | None:
    """The one of ``known`` that ``name`` is probably a typing mistake for."""
    import difflib  # rarely needed, and slow to import

    found = difflib.get_close_matches(name, known, 1, cutoff)
    return found[0] if found else None


# (section, key) in senorita.toml -> (Config field, parser)
_SCHEMA: dict[tuple[str, str], tuple[str, Callable[[Any], Any]]] = {
    ("storage", "engine"): ("engine", _parse_str),
    ("storage", "page_size"): ("page_size", parse_size),
    ("storage", "cache_size"): ("cache_size", parse_size),
    ("storage", "min_free_space"): ("min_free_space", parse_size),
    ("storage", "scrub_interval"): ("scrub_interval", parse_duration),
    ("durability", "wal_segment_size"): ("wal_segment_size", parse_size),
    ("durability", "checkpoint_wal_size"): ("checkpoint_wal_size", parse_size),
    ("durability", "checkpoint_interval"): ("checkpoint_interval", parse_duration),
    ("durability", "mode"): ("durability", _parse_str),
    ("durability", "sync_interval"): ("sync_interval", parse_duration),
    ("transactions", "max_write_set"): ("max_write_set", parse_size),
    ("transactions", "max_txn_duration"): ("max_txn_duration", parse_duration),
    ("limits", "max_record_size"): ("max_record_size", parse_size),
    ("limits", "max_nesting_depth"): ("max_nesting_depth", _parse_int),
    ("limits", "cursor_idle_timeout"): ("cursor_idle_timeout", parse_duration),
    ("limits", "max_concurrent_ops"): ("max_concurrent_ops", _parse_int),
    ("limits", "query_timeout"): ("query_timeout", parse_duration),
    ("limits", "sort_memory_limit"): ("sort_memory_limit", parse_size),
    ("limits", "max_in_values"): ("max_in_values", _parse_int),
    ("limits", "max_regex_length"): ("max_regex_length", _parse_int),
    ("data", "naive_datetime"): ("naive_datetime", _parse_str),
    ("security", "strict_values"): ("strict_values", _parse_bool),
    ("security", "encryption"): ("encryption", _parse_str),
    ("security", "key_provider"): ("key_provider", _parse_str),
    ("backup", "folder"): ("backup_folder", _parse_path),
    ("backup", "every"): ("backup_every", parse_duration),
    ("backup", "keep"): ("backup_keep", parse_duration),
    ("backup", "wal_archive"): ("wal_archive", _parse_path),
    ("observability", "slow_query_threshold"): ("slow_query_threshold", parse_duration),
    ("observability", "redact_literals"): ("redact_literals", _parse_bool),
}


@dataclass(frozen=True, slots=True)
class Config:
    """The settings of a cluster, checked. ``Cluster.config`` has those of an open
    one, and ``senorita.open(config=...)`` takes them ready-made."""

    #: ``"btree"`` keeps the data on disk, ``"memory"`` in memory. ``"auto"``: on disk
    #: if the cluster is opened with a path.
    engine: str = "auto"
    #: The page size of a new cluster on disk: a power of two from 4 to 64 KiB. It
    #: cannot be changed later.
    page_size: int = 16 * 2**10
    #: How much of the data file is kept in memory. One transaction can touch at
    #: most this much.
    cache_size: int = 64 * 2**20
    #: The size of one file of the log.
    wal_segment_size: int = 64 * 2**20
    #: A checkpoint starts once this much was written to the log since the last one.
    checkpoint_wal_size: int = 2**30
    #: A checkpoint also starts this many seconds after the last one, if something
    #: was written. The less log there is, the faster a cluster opens after a
    #: crash. Reads and commits go on during a checkpoint.
    checkpoint_interval: float = 300.0
    #: With less than this much left on the disk, the cluster is read-only until
    #: there is room again, so that a checkpoint still fits. 0 switches that off.
    min_free_space: int = 256 * 2**20
    #: Every page is read from the disk once in this many seconds, to find damage
    #: before the last good backup is gone. ``inf``: never.
    scrub_interval: float = 7 * 86400.0
    #: When a commit returns: ``"group"`` once it is durable (concurrent
    #: commits share syncs), ``"relaxed"`` as soon as it is written, with the
    #: log synced in the background every ``sync_interval``. Relaxed commits
    #: survive a crash of the process; a power loss can lose about the last
    #: ``sync_interval`` of them.
    durability: Literal["group", "relaxed"] = "group"
    #: Seconds between background syncs of relaxed commits.
    sync_interval: float = 0.1
    #: How many bytes one transaction may write. More raise ``TransactionTooLarge``.
    max_write_set: int = 64 * 2**20
    #: Seconds a transaction may stay open: then it expires (``TransactionExpired``)
    #: and is rolled back, so it cannot pin old versions for long.
    max_txn_duration: float = 60.0
    #: The size of the biggest record, as it is stored.
    max_record_size: int = 16 * 2**20
    #: How deeply dicts and lists may be nested in a record.
    max_nesting_depth: int = 100
    #: Seconds a cursor may go unread: then it expires (``TransactionExpired``)
    #: and stops pinning old versions. A cursor that keeps being read stays open.
    cursor_idle_timeout: float = 600.0
    #: ``asyncio``: how many operations of one event loop run, or wait for a
    #: thread, at once. More callers wait their turn (backpressure).
    max_concurrent_ops: int = 1024
    #: Seconds one operation may run before it is stopped, without counting
    #: the time a cursor waits for its reader. Covers every method with a
    #: filter or a pipeline except ``export_ndjson``; ``timeout=`` sets it for
    #: one call. ``inf``: no limit.
    query_timeout: float = 30.0
    #: Bytes that one sort, ``$group``, ``distinct`` or ``$lookup`` result may
    #: hold in memory, counted as the size of the records or values in storage.
    sort_memory_limit: int = 100 * 2**20
    #: Values one ``$in``, ``$nin`` or ``$all`` may list.
    max_in_values: int = 100_000
    #: Longest regular expression, in bytes.
    max_regex_length: int = 4096
    #: What to do with a ``datetime`` without a timezone: ``"reject"`` raises
    #: ``ValidationError``, ``"utc"`` takes it for UTC.
    naive_datetime: Literal["reject", "utc"] = "reject"
    #: Refuse operators such as ``{"$gt": 1}`` in plain dicts where a value could
    #: stand, so outside input cannot become an operator. Code that means them
    #: uses ``F`` or ``trusted()``. ``False`` accepts plain operator dicts.
    strict_values: bool = True
    #: ``"auto"``: a cluster is encrypted if a key provider is set. ``"none"``: it
    #: never is. A cipher's name: it must be, with that cipher if it is new.
    encryption: str = "auto"
    #: What opens an encrypted cluster: ``"keyring"`` (this Windows account) or
    #: ``"env"`` (``SENORITA_MASTER_KEY``). ``senorita.Encryption`` in code offers
    #: more, and wins.
    key_provider: str | None = None
    #: A folder, best on another disk, in which the cluster makes backups by itself,
    #: while it is open. ``senorita.restore()`` makes a cluster of one.
    backup_folder: str | None = None
    #: How often, in seconds, or as text such as ``"1d"`` or ``"6h"``. One is due when
    #: the newest one in the folder is older than that, so it does not matter how
    #: often the program is restarted. Most of them hold only what changed.
    backup_every: float = 86400.0
    #: How long they stay, in seconds, or as text such as ``"30d"``; ``inf``: for
    #: ever. Without it, all of the last day stay, and the newest one of each of the
    #: last 7 days, 4 weeks and 12 months. The newest one always stays, and so does
    #: what a backup builds on.
    backup_keep: float | None = None
    #: A folder, best on another disk, that gets a copy of the log about every
    #: half second. With it and a backup, ``senorita.restore(until=...)`` can go
    #: back to any moment.
    wal_archive: str | None = None
    #: Operations that take at least this many seconds are logged
    #: (``senorita.slow``). ``inf``: none.
    slow_query_threshold: float = 0.1
    #: The log of slow operations shows fields and operators, but no values.
    #: ``False`` shows those, too.
    redact_literals: bool = True

    def __post_init__(self) -> None:
        for names, parse in _PARSERS:
            for name in names:
                value = getattr(self, name)
                if value is None and name in _OPTIONAL_DURATIONS:
                    continue
                with errors_in(name):
                    object.__setattr__(self, name, parse(value))
        if self.engine not in ENGINES:
            raise ConfigurationError(f"unknown engine {self.engine!r}; available: {ENGINES}")
        ps = self.page_size
        if ps & (ps - 1) or not 4096 <= ps <= 65536:
            raise ConfigurationError(
                f"page_size must be a power of two from 4KiB to 64KiB, got {ps}"
            )
        if self.cache_size < 64 * ps:
            raise ConfigurationError(f"cache_size must hold at least 64 pages ({64 * ps} bytes)")
        if self.wal_segment_size < 64 * 2**10:
            raise ConfigurationError("wal_segment_size must be at least 64KiB")
        for name in _POSITIVE_FIELDS:
            if getattr(self, name) < 1:
                raise ConfigurationError(f"{name} must be at least 1")
        if self.sync_interval > _LONGEST_SYNC_INTERVAL:
            raise ConfigurationError("sync_interval is too long: nothing would be synced")
        if not 1 <= self.max_nesting_depth <= _MAX_DEPTH_CAP:
            raise ConfigurationError(f"max_nesting_depth must be between 1 and {_MAX_DEPTH_CAP}")
        mode: str = self.durability  # any string, if the caller ignored the type
        if mode not in _DURABILITY_MODES:
            hint = (
                "; 'strict' was dropped: 'group' already makes every commit durable before "
                "it returns"
                if mode == "strict"
                else ""
            )
            raise ConfigurationError(
                f"durability must be one of {_DURABILITY_MODES}, got {mode!r}{hint}"
            )
        if self.naive_datetime not in _NAIVE_POLICIES:
            raise ConfigurationError(f"naive_datetime must be one of {_NAIVE_POLICIES}")
        for name in ("strict_values", "redact_literals"):
            if not isinstance(getattr(self, name), bool):  # "false" would count as true
                raise ConfigurationError(f"{name} must be True or False")
        for name in _PATH_FIELDS:
            value = getattr(self, name)
            if isinstance(value, os.PathLike):
                object.__setattr__(self, name, os.fspath(value))
            elif value is not None and not isinstance(value, str):
                raise ConfigurationError(f"{name} must be the path of a folder")
        if self.backup_every < _SHORTEST_PAUSE:
            raise ConfigurationError(
                f"backup_every must be at least {_SHORTEST_PAUSE:.0f} seconds: a number means "
                'seconds, so write "1d" for a day, or "6h"'
            )
        if self.encryption not in ("auto", "none", *CIPHERS):
            # Without the value: it may be a passphrase in the wrong place.
            raise ConfigurationError(
                f"encryption must be one of auto, none, {', '.join(CIPHERS)}, or a "
                "senorita.Encryption(...) in code"
            )
        if self.key_provider is not None and self.key_provider not in KEY_PROVIDERS:
            raise ConfigurationError(f"key_provider must be one of {', '.join(KEY_PROVIDERS)}")

    @classmethod
    def load(
        cls,
        path: str | os.PathLike[str] | None = None,
        *,
        env: Mapping[str, str] | None = None,
        **overrides: Any,
    ) -> Config:
        """The settings of the file ``path`` (a ``senorita.toml``), of ``env`` (such as
        ``os.environ``) and of ``overrides``. The later ones win, and what none of
        them has gets its default."""
        file = None if path is None else Path(path)
        return cls._of({} if file is None else read_toml(file), file, env, overrides)

    @classmethod
    def _of(
        cls,
        sections: Mapping[str, Mapping[str, Any]],
        file: Path | None,
        env: Mapping[str, str] | None,
        overrides: Mapping[str, Any],
    ) -> Config:
        """As :meth:`load`, with ``sections`` as ``read_toml(file)`` gave them."""
        _check_names(overrides)
        values = {} if file is None else _from_file(sections, file)
        if env is not None:
            values.update(_from_env(env))
        return cls(**{**values, **overrides})

    def with_overrides(self, **overrides: Any) -> Config:
        """A copy with other values for some of the settings. Sizes and durations
        may be text, such as ``"1GiB"`` or ``"30s"``."""
        _check_names(overrides)
        return replace(self, **overrides) if overrides else self


#: How the fields are read that can be given as text.
_PARSERS: tuple[tuple[tuple[str, ...], Callable[[Any], Any]], ...] = (
    (_SIZE_FIELDS, parse_size),
    (_DURATION_FIELDS + _OPTIONAL_DURATIONS, parse_duration),
    (_COUNT_FIELDS, _parse_int),
)


#: The sections of the settings.
SECTIONS = tuple(dict.fromkeys(section for section, _ in _SCHEMA))


def _check_names(overrides: Mapping[str, Any]) -> None:
    known = [f.name for f in fields(Config)]
    for name in overrides:
        if name not in known:
            raise ConfigurationError(f"unknown configuration option {name!r}{_guess(name, known)}")


def _guess(name: str, known: Iterable[str]) -> str:
    meant = similar(name, known, 0.6)
    return f". Did you mean {meant}?" if meant else ""


def read_toml(path: Path) -> dict[str, dict[str, Any]]:
    """The sections of a ``senorita.toml``."""
    try:
        # Some editors, and PowerShell, begin a file with a byte order mark.
        data = tomllib.loads(path.read_text(encoding="utf-8-sig"))
    except OSError as exc:
        raise ConfigurationError(f"cannot read {path}: {exc}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise ConfigurationError(f"invalid TOML in {path}: {exc}") from exc
    except UnicodeDecodeError as exc:
        raise ConfigurationError(f"{path} must be saved as UTF-8: {exc.reason}") from exc
    # Nested too deeply for the parser, for example (M7 design, step 6).
    except (ValueError, RecursionError) as exc:
        raise ConfigurationError(f"invalid TOML in {path}: {type(exc).__name__}") from exc
    for section, table in data.items():
        if not isinstance(table, dict):
            raise ConfigurationError(f"{path}: top-level key {section!r} must be a [section]")
    return data


def _from_file(sections: Mapping[str, Mapping[str, Any]], path: Path) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for section, table in sections.items():
        if section in SETUP_SECTIONS:
            continue
        for key, raw in table.items():
            entry = _SCHEMA.get((section, key))
            if entry is None:
                # A file for a newer version still loads: what this one does not
                # know is ignored, with a warning.
                if section in SECTIONS:
                    guess = _guess(key, [known for place, known in _SCHEMA if place == section])
                else:
                    meant = similar(section.lower(), SECTIONS)
                    guess = f". Did you mean [{meant}]?" if meant else ""
                warnings.warn(
                    f"{path}: option [{section}].{key} is not supported in this version; "
                    f"ignored{guess}",
                    skip_file_prefixes=PACKAGE,
                )
                continue
            name, parser = entry
            with errors_in(f"{path}: [{section}] {key}"):
                value = parser(raw)
                if name in _PATH_FIELDS and value is not None:
                    value = folder_at(value, path.parent)
            values[name] = value
    return values


def _from_env(env: Mapping[str, str]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for var, raw in env.items():
        if not var.startswith("SENORITA_") or "__" not in var:
            continue  # e.g. SENORITA_ADMIN_PASSWORD is not configuration
        section, _, key = var.removeprefix("SENORITA_").lower().partition("__")
        if (section, key) in SETUP_NAMES:
            continue  # where a program's database is, not a setting of it
        entry = _SCHEMA.get((section, key))
        if entry is None:
            known = [f"{place}__{name}" for place, name in (*_SCHEMA, *sorted(SETUP_NAMES))]
            meant = similar(f"{section}__{key}", known)
            guess = f". Did you mean SENORITA_{meant.upper()}?" if meant else ""
            warnings.warn(
                f"environment variable {var} is not a known option; ignored{guess}",
                skip_file_prefixes=PACKAGE,
            )
            continue
        name, parser = entry
        with errors_in(var):
            value = parser(raw)
            if name in _PATH_FIELDS and value is not None:
                value = folder_at(value)
        values[name] = value
    return values
