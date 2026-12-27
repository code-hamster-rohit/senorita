"""Checking a cluster, repairing it, and salvaging what is left of one (M5
design, section 5).

* ``cluster.check()`` verifies every tree, and that the catalog and the trees
  belong together. ``deep=True`` also reads every page from the disk, accounts
  for every page, and compares every index with the records.
* ``cluster.repair()`` fixes what can be fixed without losing anything: indexes
  are built again from the records, and free space is found again.
* :func:`salvage` reads what can still be read of a damaged cluster into a new
  one, and leaves the damaged one as it is.
"""

from __future__ import annotations

import logging
import re
import shutil
import warnings
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import _core
from .. import _logs as logs
from .._codec import decode_record
from .._config import Config
from .._keys import encode_key, tuple_key
from ..errors import ConfigurationError, CorruptionError, DuplicateKeyError, SenoritaError
from ..storage import CHUNK_BYTES, Snapshot, TreeId, WriteBatch
from . import _catalog, _indexes, _texts
from .backup import SETTINGS, StrPath, owner
from .encryption import Encryption, opens_with

if TYPE_CHECKING:
    from .cluster import Cluster
    from .collection import Collection

__all__ = ["Problem", "RepairReport", "SalvageReport", "salvage"]

_CHUNK = 1000
_PAGES = 512


@dataclass(frozen=True, slots=True)
class Problem:
    """Something that :meth:`Cluster.check` found."""

    #: ``"catalog"``, ``"tree"``, ``"index"``, ``"record"``, ``"page"`` or
    #: ``"free space"``.
    kind: str
    #: The collection, index or page.
    where: str
    #: What is wrong with it.
    what: str
    #: Whether ``repair()`` can fix it without losing anything.
    repairable: bool
    #: For repairing: the database, the collection, and the index or tree.
    target: tuple[Any, ...] = field(default=(), repr=False)

    def __str__(self) -> str:
        return f"{self.where}: {self.what}"


@dataclass(frozen=True, slots=True)
class RepairReport:
    """What ``Cluster.repair()`` did."""

    #: What it repaired.
    fixed: list[Problem]
    #: What is left. If there is anything, restore a backup or salvage.
    left: list[Problem]

    @property
    def ok(self) -> bool:
        """Whether nothing is left to repair."""
        return not self.left


@dataclass(slots=True)
class SalvageReport:
    """What :func:`salvage` brought back."""

    #: The new cluster.
    path: Path
    #: Records per collection, as ``database.collection``.
    records: dict[str, int] = field(default_factory=dict)
    #: Records whose key was found, but that could not be read.
    lost: int = 0
    #: Records that came back, but may be older than they were, or deleted since:
    #: their newest version may have been on a damaged page. ``notes`` names them.
    unsure: int = 0
    #: Pages without any readable copy. What was in them is not in ``lost``.
    damaged_pages: int = 0
    #: Damaged or missing places in the log. One at its very end is in ``notes``.
    log_gaps: int = 0
    #: Everything else that is not as it was.
    notes: list[str] = field(default_factory=list)


# --- checking -----------------------------------------------------------------------------------


def check(cluster: Cluster, deep: bool) -> tuple[list[Problem], int]:
    """The problems of an open cluster, and how many trees it has."""
    problems: list[Problem] = []
    core = cluster._core
    with cluster._snapshot() as view:
        known: dict[TreeId, tuple[str, tuple[Any, ...], bool]] = {
            _catalog.CATALOG_TREE: ("the catalog", (), False)
        }
        try:
            trees = None if core is None else core.trees(view.ts)
            if core is not None:
                core.check_one(_catalog.CATALOG_TREE, view.ts)
            collections = list(_collections(cluster, view))
        except CorruptionError as exc:
            # Without the catalog, nothing else can be told.
            return [Problem("catalog", "the catalog", str(exc), False)], 0
        for coll, meta in collections:
            name = (coll.database.name, coll.name)
            known[int(meta["tree"])] = (coll.full_name, name, False)
            for spec in _indexes.specs_of(meta):
                where = f"index {spec.name} of {coll.full_name}"
                known[spec.tree] = (where, (*name, spec.name), True)
        damaged: set[TreeId] = set()
        if core is not None:
            assert trees is not None
            for tree in trees:
                if tree not in known:
                    what = "a tree that no collection or index uses"
                    problems.append(Problem("catalog", f"tree {tree}", what, True, (tree,)))
                    continue
                where, target, is_index = known[tree]
                try:
                    core.check_one(tree, view.ts)
                except CorruptionError as exc:
                    damaged.add(tree)
                    kind = "index" if is_index else "tree"
                    problems.append(Problem(kind, where, str(exc), is_index, target))
        if deep:
            for coll, meta in collections:
                if int(meta["tree"]) not in damaged:
                    problems += _compare(coll, meta, view, damaged)
    if deep and core is not None:
        problems += _space_and_pages(core, bool(damaged))
    return problems, len(known if core is None else trees or ())


def _collections(cluster: Cluster, view: Snapshot) -> Iterator[tuple[Collection, dict[str, Any]]]:
    for db in _catalog.list_dbs(view):
        for meta in _catalog.list_colls(view, db):
            yield cluster.database(db)[meta["name"]], meta


def _compare(
    coll: Collection, meta: Mapping[str, Any], view: Snapshot, damaged: set[TreeId]
) -> Iterator[Problem]:
    """Compare the indexes of ``coll`` with its records."""
    specs = [s for s in _indexes.specs_of(meta) if s.ready and s.tree not in damaged]
    lists = {(s.tree, field) for s in specs for field, _ in s.fields}
    lists &= _texts.only_lists(view, specs, {field for _, field in lists})
    entries = dict.fromkeys((s.name for s in specs), 0)
    wrong: dict[str, str] = {}
    unreadable = 0
    lo: bytes | None = None
    while True:
        rows, lo = view.chunk(int(meta["tree"]), lo, limit=_CHUNK)
        docs = []
        for pk, raw in rows:
            try:
                docs.append((pk, decode_record(raw)))
            except SenoritaError:
                unreadable += 1
        for spec in specs:
            wanted: dict[bytes, bytes] = {}
            for pk, doc in docs:
                keys, multikey, texts = _indexes.index_keys(spec, doc, pk)
                wanted |= dict.fromkeys(keys, pk)
                if multikey and not spec.multikey:
                    wrong[spec.name] = "it does not know that it has arrays"
                elif any((spec.tree, field) in lists for field in texts):
                    wrong[spec.name] = "it does not know that it has texts"
            entries[spec.name] += len(wanted)
            names = sorted(wanted)
            for name, found in zip(names, _many(view, spec.tree, names), strict=True):
                if found != wanted[name]:
                    wrong[spec.name] = "it lacks an entry for a record"
                    break
        if lo is None:
            break
    if unreadable:
        what = f"{unreadable} records cannot be decoded"
        yield Problem("record", coll.full_name, what, False)
    for spec in specs:
        if spec.name not in wrong and view.count(spec.tree) != entries[spec.name]:
            wrong[spec.name] = "it has entries without a record"
        if spec.name in wrong:
            target = (coll.database.name, coll.name, spec.name)
            where = f"index {spec.name} of {coll.full_name}"
            yield Problem("index", where, wrong[spec.name], True, target)


def _many(view: Snapshot, tree: TreeId, keys: list[bytes]) -> Iterator[bytes | None]:
    start = 0
    while start < len(keys):
        values = view.get_many(tree, keys[start : start + _CHUNK])
        yield from values
        start += len(values)


def _space_and_pages(core: _core.BTreeEngine, trees_damaged: bool) -> Iterator[Problem]:
    try:
        if trees_damaged:
            # Not all pages of a damaged tree can be found, so the space can be
            # accounted for only once it is repaired. (Its repair ends in a
            # compaction, which finds all free pages.) But the repair needs free
            # pages from the list.
            core.check_free_list()
        else:
            _, _, lost = core.check_space()
            if lost:
                what = f"{lost} pages are neither used nor free"
                yield Problem("free space", "the data file", what, True, ("lost",))
    except CorruptionError as exc:
        yield Problem("free space", "the data file", str(exc), True, ("damaged",))
    at: int | None = 0
    while at is not None:
        _, _, damaged, at = core.scrub(at, _PAGES)
        for page in damaged:
            yield Problem("page", f"page {page}", "it is damaged on the disk", False)


# --- repairing -----------------------------------------------------------------------------------


def repair(cluster: Cluster) -> RepairReport:
    """``Cluster.repair()``."""
    before, _ = check(cluster, deep=True)
    if not before:
        cluster._health.resume("nothing is damaged")
        return RepairReport([], [])
    core = cluster._core
    gone: list[Problem] = []
    with cluster._health.allow():
        try:
            if core is not None and any(p.target == ("damaged",) for p in before):
                # Everything below needs free pages, and the list cannot be
                # trusted. The compaction finds them again.
                core.give_up_free_list()
            for problem in before:
                if problem.kind == "index":
                    db, coll, name = problem.target
                    try:
                        cluster.database(db)[coll]._rebuild_index(name)
                    except DuplicateKeyError as exc:
                        what = f"it was dropped, because it cannot be built again: {exc}"
                        gone.append(Problem("index", problem.where, what, False))
                elif problem.kind == "catalog" and problem.target:
                    (tree,) = problem.target
                    cluster._auto._write(lambda view, batch, tree=tree: batch.drop_tree(tree))  # type: ignore[misc]
            if core is not None:
                cluster._engine.vacuum()  # frees, or gives up, the trees that went
                if core.is_compacting() or any(p.kind == "free space" for p in before):
                    cluster.compact()
        except CorruptionError as exc:
            logs.log(logging.ERROR, "repair", f"the repair did not get far: {exc}")
    after = gone + check(cluster, deep=True)[0]
    left = {(p.kind, p.where) for p in after}
    report = RepairReport([p for p in before if (p.kind, p.where) not in left], after)
    if report.ok:
        cluster._health.resume("the damage was repaired")
    logs.log(
        logging.INFO if report.ok else logging.ERROR,
        "repair",
        f"repaired {len(report.fixed)} problems, {len(report.left)} are left",
        fixed=[str(p) for p in report.fixed],
        left=[str(p) for p in report.left],
    )
    return report


# --- salvaging ----------------------------------------------------------------------------------


_NAMES = re.compile(rb"\x20([^\x00]*)\x00")


def _names(key: bytes) -> list[str]:
    """The texts in a catalog key. All names in it are plain ASCII."""
    return [part.decode("utf-8", "replace") for part in _NAMES.findall(key)]


def salvage(
    source: StrPath,
    target: StrPath,
    *,
    encryption: Encryption | str | None = None,
    config: Config | None = None,
) -> SalvageReport:
    """Bring everything that can still be read of the damaged cluster in
    ``source`` into a new cluster in ``target``. The data and the log in
    ``source`` are not changed; no program may have it open.

    ``encryption`` opens the damaged cluster if it is encrypted, and the new one,
    which gets keys of its own. The new cluster gets the settings file of the
    damaged one; ``config`` is used instead while salvaging.

    Records whose collection's name is lost go to the database ``salvaged``.
    Keep the damaged cluster until you have looked at the report.
    """
    from .cluster import open_cluster

    encryption = opens_with(encryption)
    path = Path(target).absolute()
    if not Path(source).is_dir():
        raise ConfigurationError(f"there is no cluster in {source}")
    if path.exists() and (not path.is_dir() or any(path.iterdir())):
        raise ConfigurationError(f"{path} exists and is not an empty folder")
    raw = None if encryption is None else encryption._raw()
    damaged = _core.Salvage(source, owner(), raw)
    try:
        found = damaged.found()
        report = SalvageReport(
            path, damaged_pages=found["damaged_pages"], log_gaps=found["log_gaps"]
        )
        if found["unknown_leaves"]:
            report.notes.append(
                f"{found['unknown_leaves']} pages with records do not say where they belong"
            )
        if found["log_tail"]:
            report.notes.append(
                f"the log ends in {found['log_tail']} bytes that cannot be read: a commit that a "
                "crash cut off, or damage. Either way, that commit is not in the new cluster"
            )
        if encryption is not None:
            encryption = replace(encryption, recovery_key=None)
        settings = Path(source) / SETTINGS
        if settings.is_file():
            if not path.exists():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.mkdir(0o700)
            shutil.copyfile(settings, path / SETTINGS)
            config = config or Config.load(path / SETTINGS)
        config = config or Config()
        if encryption is None and config.encryption == "auto" and config.key_provider is None:
            config = config.with_overrides(encryption="none")  # like the damaged one
        # A backup of half of it would become the newest one there is.
        config = config.with_overrides(backup_folder=None)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            cluster = open_cluster(path, create=True, config=config, encryption=encryption)
        with cluster:
            try:
                _Salvage(damaged, cluster, report).run()
            except BaseException as exc:
                exc.add_note(f"{path} holds only what was salvaged before this happened")
                raise
    finally:
        damaged.close()
    total = sum(report.records.values())
    logs.log(
        logging.WARNING,
        "salvage",
        f"salvaged {total} records from {source}; {report.lost} could not be read, and "
        f"{report.damaged_pages} pages are damaged",
        records=total,
        lost=report.lost,
        damaged_pages=report.damaged_pages,
    )
    return report


class _Salvage:
    def __init__(self, damaged: _core.Salvage, cluster: Cluster, report: SalvageReport) -> None:
        self._damaged = damaged
        self._cluster = cluster
        self._report = report
        self._migrations: list[tuple[str, dict[str, Any]]] = []

    def _rows(self, tree: TreeId) -> Iterator[tuple[list[tuple[bytes, bytes]], set[bytes]]]:
        """Chunks of entries, and the keys among them whose value may be older
        than it was."""
        self._damaged.start(tree)
        done = False
        while not done:
            rows, lost, done, unsure = self._damaged.rows(_CHUNK, CHUNK_BYTES)
            self._report.lost += lost
            yield rows, set(unsure)

    def run(self) -> None:
        trees = set(self._damaged.trees())
        collections, databases = self._catalog()
        for db in databases:
            self._cluster.create_database(db, exist_ok=True)
        self._cluster._auto._write(self._put_migrations)
        indexes: set[TreeId] = set()
        for (db, name), meta in collections.items():
            key = _catalog.key_of(meta)
            coll = self._cluster.database(db).create_collection(name, key=key, exist_ok=True)
            tree = int(meta["tree"])
            self._fill(coll, tree, key)
            trees.discard(tree)
            for spec in _indexes.specs_of(meta):
                indexes.add(spec.tree)
                self._index(coll, spec)
        for tree in sorted(trees - indexes - {_catalog.CATALOG_TREE}):
            self._orphan(tree)

    def _catalog(self) -> tuple[dict[tuple[str, str], dict[str, Any]], set[str]]:
        """Collections and databases, as far as the catalog can be read."""
        collections: dict[tuple[str, str], dict[str, Any]] = {}
        databases: set[str] = set()
        bad = unsure = 0
        for rows, older in self._rows(_catalog.CATALOG_TREE):
            unsure += len(older)
            for key, raw in rows:
                names = _names(key)
                try:
                    meta = decode_record(raw)
                    if names[0] == "texts":
                        pass  # the new indexes make their own
                    elif key == tuple_key("db", *names[1:]):
                        databases.add(names[1])
                    elif key == tuple_key("coll", *names[1:]):
                        int(meta["tree"])
                        databases.add(names[1])
                        collections[names[1], names[2]] = meta
                    elif key == tuple_key("migration", names[1], meta.get("version")):
                        databases.add(names[1])
                        self._migrations.append((names[1], meta))
                except SenoritaError, KeyError, IndexError, TypeError, ValueError:
                    bad += 1
        bad += self._report.lost
        gone = _catalog.CATALOG_TREE not in self._damaged.trees()
        if bad or gone or self._damaged.is_torn(_catalog.CATALOG_TREE):
            what = "all" if gone else f"{bad} entries" if bad else "a part"
            self._report.notes.append(
                f"{what} of the catalog cannot be read. If Database.migrations() is not "
                "what you expect, do not run your program before it is"
            )
        if unsure:
            self._report.notes.append(
                f"{unsure} entries of the catalog may be older than they were, or deleted since: "
                "their newest version may have been on a damaged page. Check the collections, "
                "their indexes and Database.migrations()"
            )
        return collections, databases

    def _put_migrations(self, view: Snapshot, batch: WriteBatch) -> None:
        """Without this, they would be applied again."""
        for db, meta in self._migrations:
            _catalog.put_migration(batch, db, meta["version"], meta["name"], meta["applied"])

    def _fill(self, coll: Collection, tree: TreeId, key: str) -> None:
        """Copy the records in ``tree``, whose key is ``key``."""
        count = 0
        unsure: list[Any] = []
        for rows, older in self._rows(tree):
            good = [(pk, raw) for pk, raw in rows if _is_record(pk, raw, key)]
            self._report.lost += len(rows) - len(good)
            if good:
                _put_raw(coll, good)
                count += len(good)
            unsure += [decode_record(raw)[key] for pk, raw in good if pk in older]
        self._report.records[coll.full_name] = count
        if self._damaged.is_torn(tree):
            self._report.notes.append(
                f"records of {coll.full_name} may be missing: a page that held some cannot be read"
            )
        if unsure:
            self._report.unsure += len(unsure)
            self._report.notes.append(
                f"{len(unsure)} records of {coll.full_name} may be older than they were, or "
                f"deleted since: their newest version may have been on a damaged page. {key}: "
                + ", ".join(map(repr, unsure))
            )

    def _index(self, coll: Collection, spec: _indexes.IndexSpec) -> None:
        try:
            coll.create_index(
                list(spec.fields),
                unique=spec.unique,
                name=spec.name,
                expire_after=spec.expire_after,
            )
        except SenoritaError as exc:
            # For example, records that replaced each other in a unique index.
            self._report.notes.append(f"index {spec.name} of {coll.full_name} is missing: {exc}")

    def _orphan(self, tree: TreeId) -> None:
        """A tree that the catalog does not know (any more): a collection, if
        what is in it are records."""
        self._damaged.start(tree)
        rows, _, _, _ = self._damaged.rows(20, CHUNK_BYTES)
        keys = (_key_of(pk, raw) for pk, raw in rows)
        key = next((key for key in keys if key is not None), None)
        if key is not None:
            name = f"tree_{tree}"
            coll = self._cluster.database("salvaged").create_collection(name, key=key)
            self._fill(coll, tree, key)
            self._report.notes.append(f"the name of collection salvaged.{name} is lost")


def _is_record(pk: bytes, raw: bytes, key: str) -> bool:
    try:
        return encode_key(decode_record(raw)[key], "utc") == pk
    except SenoritaError, KeyError, TypeError, ValueError:
        return False


def _key_of(pk: bytes, raw: bytes) -> str | None:
    """The name of a record's key, which is its first field. ``None``: it is no record."""
    try:
        name = next(iter(decode_record(raw)), None)
    except SenoritaError, TypeError, ValueError:
        return None
    return name if name is not None and _is_record(pk, raw, name) else None


def _put_raw(coll: Collection, rows: list[tuple[bytes, bytes]]) -> None:
    """Write encoded records as they are."""

    def op(view: Snapshot, batch: WriteBatch) -> None:
        tree = coll._tree(view)
        assert tree is not None
        for pk, raw in rows:
            batch.put(tree, pk, raw)

    coll._ctx._write(op)
