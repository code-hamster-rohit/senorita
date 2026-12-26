"""Type stubs for the compiled extension (crates/senorita-python)."""

import os
import uuid
from collections.abc import Callable
from collections.abc import Set as AbstractSet
from typing import Any, Literal

__version__: str

RawKey = tuple[str, bytes | None, str | None, str]
Path = str | os.PathLike[str]
#: What a batch does: (kind, tree, key or keys, value or values).
Op = tuple[int, int, bytes | list[bytes] | None, bytes | list[bytes] | None]

def crc32c(data: bytes | bytearray, crc: int = 0) -> int:
    """CRC32C (Castagnoli) of ``data``, optionally continuing from ``crc``."""

class NotAtOnce(Exception):
    """A read for the thread of an event loop would have to wait, or would take long."""

class BTreeEngine:
    def __init__(
        self,
        path: str,
        *,
        create: bool,
        page_size: int,
        cache_pages: int,
        wal_segment_size: int,
        checkpoint_wal_size: int,
        owner: str,
        durability: str = "group",
        sync_interval: float = 0.1,
        encryption: RawKey | None = None,
        keep_log: bool = False,
    ) -> None:
        """``encryption``: the key provider, its passphrase or key, a recovery
        key to open the cluster with instead, and the cipher of a new one.
        ``keep_log``: delete nothing of the log until ``start_archive()``."""
    @property
    def closed(self) -> bool: ...
    def at_once(self) -> BTreeEngine:
        """The same engine for the thread of an event loop: a read raises
        ``NotAtOnce`` where it would have to wait for a commit or for the disk, or if
        it is not small, or finds much."""
    # Reads see the state as of ``ts`` (from ``snapshot()``), or as of the
    # newest visible commit when ``ts`` is None.
    def get(self, tree: int, key: bytes, ts: int | None = None) -> bytes | None: ...
    def scan(
        self,
        tree: int,
        lo: bytes | None = None,
        hi: bytes | None = None,
        reverse: bool = False,
        limit: int | None = None,
        ts: int | None = None,
    ) -> list[tuple[bytes, bytes]]: ...
    def chunk(
        self,
        tree: int,
        lo: bytes | None,
        hi: bytes | None,
        reverse: bool,
        limit: int,
        max_bytes: int,
        ts: int,
    ) -> tuple[list[tuple[bytes, bytes]], bytes | None]:
        """The first entries: up to ``limit``, fewer if they hold ``max_bytes`` or
        take long to find. Returns (entries, where the rest begins or ``None``)."""
    def select(
        self,
        tree: int,
        lo: bytes | None,
        hi: bytes | None,
        reverse: bool,
        limit: int,
        max_bytes: int,
        looks: int,
        matcher: Matcher | None,
        docs: bool,
        records: int | None,
        ts: int,
        into: Grouper | Sorter | None = None,
    ) -> tuple[list[tuple[bytes, bytes]], list[int] | None, int, int, bytes | None]:
        """``chunk`` without the entries that ``matcher`` rules out: see
        ``Snapshot.select`` in ``storage/base.py``."""
    def documents(
        self,
        tree: int,
        lo: bytes | None,
        hi: bytes | None,
        reverse: bool,
        limit: int,
        max_bytes: int,
        looks: int,
        matcher: Matcher | None,
        records: int | None,
        ts: int,
        decoder: Decoder,
    ) -> tuple[list[dict[str, Any]], tuple[bytes, bytes] | None, int, bytes | None] | None:
        """A ``select`` whose records come decoded: see ``Snapshot.documents`` in
        ``storage/base.py``."""
    def get_many(
        self,
        tree: int,
        keys: list[bytes],
        ts: int | None = None,
        max_bytes: int | None = None,
    ) -> list[bytes | None]:
        """The values of the first keys, at least one: it stops once they hold
        ``max_bytes``, or if they take long to read."""
    def count(self, tree: int, ts: int | None = None) -> int: ...
    def count_from(
        self,
        tree: int,
        start: bytes | None,
        budget: int,
        ts: int | None = None,
        end: bytes | None = None,
    ) -> tuple[int, bytes | None]:
        """Part of ``count``: the keys before ``end``, until ``budget`` versions were
        looked at. Returns (keys counted, key to go on from or None)."""
    def snapshot(self) -> tuple[int, int]:
        """Register a snapshot: returns (snapshot id, timestamp)."""
    def release(self, snapshot_id: int) -> bool: ...
    def commit(
        self,
        ops: list[Op],
        read_ts: int | None = None,
        durability: str | None = None,
    ) -> int:
        """Commit atomically; returns the commit timestamp. ``durability``
        ("group" or "relaxed") overrides the engine's mode for this commit."""
    def vacuum(self, budget: int = 10_000) -> dict[str, Any]:
        """Remove versions that nobody can read any more, for about ``budget``
        of them. ``examined`` and ``removed`` count them; ``trees_freed`` counts
        dropped trees that are gone now, and ``abandoned`` those that were
        damaged: a compaction has to find their pages. ``finished``: that was the
        end of a pass over everything."""

    def checkpoint(self) -> None: ...
    def encryption(self) -> dict[str, Any] | None:
        """How the cluster is encrypted: ``cipher``, ``key_provider``,
        ``recovery_key``, ``data_key`` and ``rotating``; ``None`` if it is not."""
    def set_key_source(self, provider: str, secret: bytes | None) -> None: ...
    def create_recovery_key(self) -> str: ...
    def rotate_master_key(self, provider: str, secret: bytes | None) -> str | None: ...
    def rotate_data_key(self) -> None: ...
    def enable_encryption(self, provider: str, secret: bytes | None, cipher: str) -> None: ...
    def reencrypt_step(self, budget: int) -> tuple[int, int, bool, bool]:
        """Returns (pages looked at, all pages, whether it is finished, whether
        it only waits for a backup or the archive, which need the old log)."""
    def trouble(self) -> tuple[str, str] | None:
        """Why the cluster should not be written to: "damage" or "failed sync",
        and the message."""
    def report_damage(self, what: str) -> None: ...
    def forget_damage(self) -> None: ...
    def checkpoint_if_older_than(self, seconds: float) -> bool: ...
    def checkpoint_if_due(self) -> bool: ...
    def checkpoints(self) -> dict[str, Any]: ...
    def start_archive(self, dir: Path) -> str:
        """Returns how it goes on from what was there: "continued", "gap" or
        "new history"."""
    def archive_step(self) -> None: ...
    def archive_behind(self) -> int | None:
        """Bytes of log that the archive does not have yet, or ``None`` without
        an archive. Before ``start_archive()`` that is all that ``keep_log`` keeps."""
    def archive_upto(self) -> int | None:
        """Where the log that the archive does not have yet begins: everything
        before is archived, the rest is kept until it is. ``None`` without an
        archive."""
    def start_compaction(self) -> None: ...
    def is_compacting(self) -> bool: ...
    def compact_step(self, budget: int) -> tuple[bool, int, int, int]:
        """Returns (finished, pages moved, pages looked at, pages of the file)."""
    def trees(self, ts: int | None = None) -> list[int]: ...
    def check_one(self, tree: int, ts: int | None = None) -> None: ...
    def give_up_free_list(self) -> None: ...
    def check_space(self) -> tuple[int, int, int]:
        """Account for every page: (used, free, lost)."""
    def check_free_list(self) -> None: ...
    def scrub(self, at: int, pages: int) -> tuple[int, list[int], list[int], int | None]:
        """Compare up to ``pages`` pages from ``at`` on with their checksums. Returns
        (pages checked, healed, damaged, where to go on or ``None`` at the end)."""
    def backup(
        self,
        dir: Path,
        since: int | None = None,
        key: tuple[str, bytes | None] | None = None,
    ) -> dict[str, Any]: ...
    def check(self) -> dict[int, int]: ...
    def page_count(self) -> int: ...
    def stats(self) -> dict[str, Any]: ...
    def close(self) -> str | None:
        """Returns why the last checkpoint failed, if it did: that loses
        nothing, because the log has everything."""

def restore(
    backups: list[Path],
    target: Path,
    *,
    end: int,
    archive: Path | None = None,
    until: tuple[str, int] | None = None,
    encryption: RawKey | None = None,
    cache_pages: int = 4096,
) -> tuple[int, int, bool]:
    """Returns (last commit timestamp, its time, whether the log reached
    ``until``)."""

def encode_record(doc: object, max_size: int, max_depth: int, check_names: bool) -> bytes | None:
    """The record codec (``senorita._codec``) in Rust: the bytes of a usual
    record, or ``None`` to leave it to the Python codec."""

def new_records(
    records: list[Any], start: int, name: str, max_size: int, max_depth: int
) -> tuple[list[Any], list[bytes], list[bytes]]:
    """Encode some new ``records``, from the one at ``start`` up to the first one that is
    not usual. ``name`` is the field that identifies a record: it comes first, and a
    record without it gets a new ``_id`` or ``id``. Returns what identifies each of them,
    its key and its bytes."""

def new_id() -> str:
    """See ``senorita.new_id``."""

def uuid7() -> uuid.UUID:
    """See ``senorita.uuid7``."""

def encode_key(value: object) -> bytes | None:
    """``senorita._keys.encode_key`` in Rust: the key of a usual value, or
    ``None`` to leave it to the Python code."""

class Salvage:
    """A damaged cluster, opened for reading what is left of it."""

    def __init__(self, path: Path, owner: str, encryption: RawKey | None = None) -> None: ...
    def found(self) -> dict[str, int]: ...
    def trees(self) -> list[int]: ...
    def is_torn(self, tree: int) -> bool:
        """Whether a page with entries of the tree is missing. The pages beside
        it say so: nothing tells of the only one."""

    def start(self, tree: int) -> None: ...
    def rows(
        self, limit: int, max_bytes: int
    ) -> tuple[list[tuple[bytes, bytes]], int, bool, list[bytes]]:
        """Returns (entries, keys whose value is lost, whether these were the last,
        keys of entries whose value may be older than it was: the newer versions
        may have been on a damaged page)."""
    def close(self) -> None: ...

class Histogram:
    """How long something took, many times over."""

    def __init__(self) -> None: ...
    def record(self, nanoseconds: int) -> None: ...
    def summary(self) -> dict[str, float]:
        """``count``, and in seconds ``sum``, ``max``, ``p50``, ``p95``, ``p99``, ``p999``."""

class Regex:
    """A linear-time regular expression (Rust ``regex`` syntax; flags i, m, s, x)."""

    def __init__(self, pattern: str, flags: str = "", max_length: int = 4096) -> None: ...
    def is_match(self, text: str) -> bool: ...
    @property
    def pattern(self) -> str: ...
    @property
    def flags(self) -> str: ...

class Decoder:
    """Decodes stored records: whole, or only the top-level fields that a query
    needs (M6 design, step 8): ``names``, or with ``keep`` false, all but
    ``names``. ``shape`` says what they become: dicts, or what ``records.py``
    has for them."""

    def __init__(
        self,
        names: AbstractSet[str] = ...,
        keep: bool = False,
        shape: Literal["dict", "record", "draft"] = "dict",
    ) -> None: ...
    def decode(self, record: bytes) -> Any:
        """The record with those fields, in its order. A damaged one raises what
        ``python_decode_record`` raises, also if the damage is elsewhere in it."""
    def quickly(self, record: object) -> Any:
        """The same, but ``None`` for what ``decode`` leaves to the Python codec:
        unusual records and damaged ones."""
    def pick(self, record: dict[str, Any]) -> Any:
        """Those fields of a record that was decoded with more."""

class FieldsAsAttributes(dict[str, Any]):
    """A dict whose fields are attributes, too. An attribute of the class, such as
    ``items``, goes before a field."""

    def __getattr__(self, name: str) -> Any: ...

def use_classes(
    record: type,
    part: type,
    draft: type,
    list: type,
    missing: Callable[[Any, str], AttributeError],
) -> None:
    """What ``Decoder`` makes, and the error for a field that is not there."""

def as_record(fields: dict[str, Any]) -> Any:
    """``Record(fields)``, for a dict that nobody else has."""

class Matcher:
    """A filter for stored records, answering without decoding them (M6 design,
    step 5). Made from ``query.compile_query``'s description of a filter."""

    def __init__(self, program: tuple[Any, ...]) -> None: ...
    def matches(self, record: bytes) -> bool | None:
        """``True``, ``False``, or ``None`` when the Python predicate has to decide."""
    def select(self, items: list[Any]) -> list[int]:
        """The items worth decoding, in order: ``i`` for one that matches, ``~i``
        for one the Python predicate has to decide. An item is a stored record,
        a ``(key, record)`` pair, or ``None`` (never picked)."""
    def verdicts(self, items: list[Any]) -> bytes:
        """One answer per item: 1 matches, 0 does not (or ``None``: no record),
        2 the Python predicate has to decide."""

class IndexKeys:
    """The entries of stored records in the index on ``fields`` (paths, each with its
    direction): what ``_indexes.index_keys()`` says of the decoded records. Both methods
    return ``None`` if Python has to look at a record."""

    def __init__(self, fields: tuple[tuple[str, int], ...], unique: bool) -> None: ...
    def change(
        self, pk: bytes, old: bytes | None, new: bytes | None
    ) -> tuple[list[bytes], list[bytes], bool, frozenset[str]] | None:
        """What the index has to change when the record with the primary key ``pk`` goes
        from ``old`` to ``new``: the keys that go and those that come, in order. Then
        whether ``new`` makes the index multikey, and the fields where it has a text."""
    def many(
        self, pks: list[bytes], records: list[bytes]
    ) -> tuple[list[bytes], list[bytes], bool, frozenset[str]] | None:
        """The entries of all these records, in order: the key of each, and the primary key
        that it leads to. The rest as in :meth:`change`. ``None`` also if two of them have
        the same key, in a unique index."""

class Sorter:
    """Puts stored records in the ``order`` of these fields, each with 1 or -1, without
    decoding them (M7 design, step 10). It keeps the first ``most`` of them (``None``: all).
    ``memory``: the bytes that the records which it keeps can have.

    The *place* of a record in the order is what ``shape.compile_sort()`` says about it, its
    parts joined. ``after``: a place, and the primary key of the record there; only what
    comes after it counts."""

    def __new__(
        cls,
        order: list[tuple[tuple[str, ...], int]],
        most: int | None,
        memory: int,
        after: bytes | None = None,
    ) -> Sorter: ...
    def take(self, key: bytes, record: bytes) -> bool:
        """Give it a record, with its primary key. ``False``: there is something in it that
        only Python knows. Then it comes with :meth:`put`."""
    def put(self, place: bytes, key: bytes, record: bytes) -> None:
        """Give it a record with its place."""
    @property
    def full(self) -> bool:
        """Whether its records are more than ``memory``. Then it takes no more."""
    def finish(self, skip: int) -> None:
        """It has all of them. What comes out begins after the first ``skip``."""
    def rows(self, most: int) -> list[tuple[bytes, bytes]]:
        """The next records in order, up to ``most``, each with its primary key."""
    def documents(
        self, most: int, decoder: Decoder
    ) -> tuple[list[Any], tuple[bytes, bytes] | None]:
        """The next records in order, up to ``most``, or fewer if they are large: what
        ``decoder`` makes of them, and the last one as in :meth:`rows`. If one of them is
        damaged, that is an error, once those before it are handed out."""

class Grouper:
    """Groups stored records, and adds them up, without decoding them (M7 design,
    step 10). At the first record with something that it does not know it gives up,
    and Python has to start again from the first one.

    ``most``: groups, at most. ``memory``: the bytes that they can hold. ``digits``:
    see ``totals.exact_digits``."""

    @staticmethod
    def stage(
        unwind: tuple[tuple[str, ...], bool] | None,
        key: tuple[str, Any],
        totals: list[tuple[str, str, tuple[str, Any]]],
        *,
        most: int,
        memory: int,
        digits: int,
    ) -> Grouper:
        """For a ``$group`` with the expression ``key`` (see ``expr.described``) and
        ``totals``: the name of each, what it does, and with which expression.
        ``unwind``: the path of an ``$unwind`` before it, and whether that keeps
        records without elements."""
    @staticmethod
    def words(
        by: list[tuple[str, ...]],
        op: str,
        value: tuple[str, ...] | None,
        *,
        most: int,
        memory: int,
        digits: int,
    ) -> Grouper:
        """For the words of ``selection.py``: what ``op`` says about the values at the
        path ``value`` in each group by the values at the paths ``by``."""
    def take(self, records: list[bytes]) -> bool:
        """Give it the next records. ``False``: it has given up."""
    def finish(self) -> bool:
        """It has all of them. ``False``: it has given up, now or before."""
    @property
    def taken(self) -> int:
        """How many records it has."""
    @property
    def over(self) -> Literal["unusual", "groups", "memory"] | None:
        """Why it has given up: something that only Python knows, too many groups, or
        too much for its memory."""
    def rows(self, start: int, most: int) -> list[dict[str, Any]]:
        """The results of a ``$group``, from the one with the number ``start`` on."""
    def answers(self) -> dict[Any, Any]:
        """The results of the words, by group."""
