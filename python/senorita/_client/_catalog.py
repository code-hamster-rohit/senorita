"""The system catalog: databases and collections, stored in tree 0 of the engine.

Because the catalog is an ordinary tree, catalog changes travel in the same
atomic write batch as the data they describe (plan section 7.2).

Keys (tuple encodings, so they sort like tuples)::

    ("db", <db>)              -> {"name", "created"}
    ("coll", <db>, <coll>)    -> {"name", "tree", "created", "options", "indexes"}
    ("meta", "format")        -> {"version"}: how the cluster is laid out
    ("meta", "next_tree")     -> {"value"}
    ("meta", "backup")        -> {"time", "history", "to", "ids"}: the last backup
    ("texts", <tree of an index>, <field>, <uuid>)
                              -> {"tree", "field"}: see ``_texts.py``
    ("migration", <db>, <n>)  -> {"version", "name", "applied"}

All of it is specified in ``docs/format.md``.
"""

from __future__ import annotations

import datetime as _dt
import functools
from dataclasses import dataclass
from typing import Any

from .._codec import decode_record, encode_record
from .._core import uuid7
from .._keys import tuple_key
from ..errors import CorruptionError, IncompatibleFormatError
from ..storage import Snapshot, TreeId, WriteBatch
from ._indexes import IndexSpec, specs_of

CATALOG_TREE: TreeId = 0
#: The field that identifies a record, in a collection that names no other.
DEFAULT_KEY = "_id"
#: The one in collections made with the simple syntax. Records that come
#: without it get one (``_ids.new_id``), as with ``_id``.
SIMPLE_KEY = "id"
#: The version of what Senorita lays out in the engine's trees: the key
#: encoding, the trees of a collection and the catalog's records (M7 design,
#: step 3). A cluster without the record is of version 1.
LAYOUT_VERSION = 1
#: Encoded as in version 1 in every later version, so that any build finds it.
_FORMAT_KEY = tuple_key("meta", "format")
_NEXT_TREE_KEY = tuple_key("meta", "next_tree")
_BACKUP_KEY = tuple_key("meta", "backup")
_BACKUPS_KEPT = 100
_PREFIX_END = b"\xff"  # greater than every type tag, so prefix + 0xff bounds a prefix scan


def _encode(meta: dict[str, Any]) -> bytes:
    return encode_record(meta, check_names=False, naive="utc")


def _now() -> _dt.datetime:
    return _dt.datetime.now(_dt.UTC)


def _scan_prefix(view: Snapshot, prefix: bytes) -> list[dict[str, Any]]:
    return [decode_record(raw) for _, raw in view.scan(CATALOG_TREE, prefix, prefix + _PREFIX_END)]


def get_db(view: Snapshot, db: str) -> dict[str, Any] | None:
    raw = view.get(CATALOG_TREE, tuple_key("db", db))
    return None if raw is None else decode_record(raw)


def list_dbs(view: Snapshot) -> list[str]:
    return [meta["name"] for meta in _scan_prefix(view, tuple_key("db"))]


def get_coll(view: Snapshot, db: str, coll: str) -> dict[str, Any] | None:
    raw = view.get(CATALOG_TREE, coll_key(db, coll))
    return None if raw is None else decode_record(raw)


def coll_key(db: str, coll: str) -> bytes:
    """The catalog key of a collection."""
    return tuple_key("coll", db, coll)


@dataclass(frozen=True, slots=True)
class Layout:
    """A collection's catalog record, decoded once for all the operations that
    read it (M6 design, step 4).

    Layouts are shared between operations and threads: nothing may change
    ``meta``. Code that writes new metadata builds a new dict from it.
    """

    meta: dict[str, Any]
    tree: TreeId
    specs: tuple[IndexSpec, ...]
    #: The indexes that make records expire (``expire_after``), also while
    #: they are being built.
    expiring: tuple[IndexSpec, ...]
    #: The collection's key: the field that identifies a record.
    key: str


def coll_layout(view: Snapshot, key: bytes) -> Layout | None:
    """The layout of the collection whose catalog key is ``key``, as ``view`` sees it."""
    raw = view.get(CATALOG_TREE, key)
    return None if raw is None else _layout_of(raw)


# Keyed by the record's bytes: whatever snapshot read them, the same bytes say
# the same thing, so an entry never goes stale. Metadata changes rarely, so a
# few hundred entries hold every collection that is in use.
@functools.lru_cache(maxsize=512)
def _layout_of(raw: bytes) -> Layout:
    meta = decode_record(raw)
    specs = tuple(specs_of(meta))
    expiring = tuple(spec for spec in specs if spec.expire_after is not None)
    return Layout(meta, int(meta["tree"]), specs, expiring, key_of(meta))


def key_of(meta: dict[str, Any]) -> str:
    """The name of a collection's key."""
    return str(meta.get("options", {}).get("key", DEFAULT_KEY))


def list_colls(view: Snapshot, db: str) -> list[dict[str, Any]]:
    return _scan_prefix(view, tuple_key("coll", db))


def put_db(batch: WriteBatch, db: str, meta: dict[str, Any] | None = None) -> None:
    meta = meta or {"name": db, "created": _now()}
    batch.put(CATALOG_TREE, tuple_key("db", db), _encode({**meta, "name": db}))


def delete_db(batch: WriteBatch, db: str) -> None:
    batch.delete(CATALOG_TREE, tuple_key("db", db))


def put_coll(batch: WriteBatch, db: str, coll: str, meta: dict[str, Any]) -> None:
    batch.put(CATALOG_TREE, coll_key(db, coll), _encode({**meta, "name": coll}))


def delete_coll(batch: WriteBatch, db: str, coll: str) -> None:
    batch.delete(CATALOG_TREE, coll_key(db, coll))


def drop_coll(view: Snapshot, batch: WriteBatch, db: str, meta: dict[str, Any]) -> None:
    """Drop the collection with the catalog record ``meta``, and its indexes."""
    batch.drop_tree(int(meta["tree"]))
    for index in meta.get("indexes", []):
        drop_index(view, batch, int(index["tree"]))
    delete_coll(batch, db, meta["name"])


def drop_index(view: Snapshot, batch: WriteBatch, tree: TreeId) -> None:
    """Drop the tree of an index, and the notes about it."""
    batch.drop_tree(tree)
    lo = tuple_key("texts", tree)
    for key, _ in view.scan(CATALOG_TREE, lo, lo + _PREFIX_END):
        batch.delete(CATALOG_TREE, key)


@functools.lru_cache(maxsize=1024)
def _texts_range(tree: TreeId, field: str) -> tuple[bytes, bytes]:
    lo = tuple_key("texts", tree, field)
    return lo, lo + _PREFIX_END


def has_texts(view: Snapshot, tree: TreeId, field: str) -> bool:
    """Whether there is a note that ``field`` of the index in ``tree`` held a
    text (``_texts.py``)."""
    return next(view.scan(CATALOG_TREE, *_texts_range(tree, field), limit=1), None) is not None


def put_texts(batch: WriteBatch, tree: TreeId, field: str) -> None:
    key = tuple_key("texts", tree, field, uuid7())
    batch.put(CATALOG_TREE, key, _encode({"tree": tree, "field": field}))


def check_coll(batch: WriteBatch, db: str, coll: str, key: bytes | None = None) -> None:
    """Make ``batch`` conflict with any change to the collection's metadata
    since its snapshot (an index added, dropped or finished, a rename...), so
    a write is never based on metadata that changed under it. ``key``: the
    collection's catalog key, if the caller has it."""
    batch.check(CATALOG_TREE, coll_key(db, coll) if key is None else key)


def drop_db(view: Snapshot, batch: WriteBatch, db: str) -> bool:
    """Drop a database, its collections and their indexes. False if it does not exist."""
    if get_db(view, db) is None:
        return False
    for meta in list_colls(view, db):
        drop_coll(view, batch, db, meta)
    for migration in list_migrations(view, db):
        delete_migration(batch, db, migration["version"])
    delete_db(batch, db)
    return True


def list_migrations(view: Snapshot, db: str) -> list[dict[str, Any]]:
    """What was applied to a database, by version."""
    return _scan_prefix(view, tuple_key("migration", db))


def put_migration(
    batch: WriteBatch, db: str, version: int, name: str, applied: _dt.datetime | None = None
) -> None:
    meta = {"version": version, "name": name, "applied": applied or _now()}
    batch.put(CATALOG_TREE, tuple_key("migration", db, version), _encode(meta))


def delete_migration(batch: WriteBatch, db: str, version: int) -> None:
    batch.delete(CATALOG_TREE, tuple_key("migration", db, version))


def last_backup(view: Snapshot) -> dict[str, Any] | None:
    """What the cluster remembers of its backups: the ``time`` of the last one,
    its ``history``, where its log ends (``to``), and the ``ids`` of that one
    and those before it."""
    raw = view.get(CATALOG_TREE, _BACKUP_KEY)
    return None if raw is None else decode_record(raw)


def put_backup(
    view: Snapshot, batch: WriteBatch, id: str, time: _dt.datetime, history: str, to: int
) -> None:
    last = last_backup(view)
    ids = [*([] if last is None else last["ids"]), id][-_BACKUPS_KEPT:]
    meta = {"time": time, "history": history, "to": to, "ids": ids}
    batch.put(CATALOG_TREE, _BACKUP_KEY, _encode(meta))


def allocate_tree(view: Snapshot, batch: WriteBatch) -> TreeId:
    """Reserve a new tree id, and create its empty tree in the same batch: so
    that the first writes of concurrent transactions into it conflict only on
    their keys (M7 design, step 4). Call at most once per batch (ids are
    never reused)."""
    raw = view.get(CATALOG_TREE, _NEXT_TREE_KEY)
    if raw is None:  # the cluster's first tree: say how its trees are laid out
        batch.put(CATALOG_TREE, _FORMAT_KEY, _encode({"version": LAYOUT_VERSION}))
    tree = 1 if raw is None else int(decode_record(raw)["value"])
    batch.put(CATALOG_TREE, _NEXT_TREE_KEY, _encode({"value": tree + 1}))
    batch.create_tree(tree)
    return tree


def check_layout(view: Snapshot) -> None:
    """Raise ``IncompatibleFormatError`` if a newer Senorita laid this cluster
    out, before anything reads or writes it."""
    raw = view.get(CATALOG_TREE, _FORMAT_KEY)
    if raw is None:
        return  # version 1, from before the record existed
    version = decode_record(raw).get("version")
    if type(version) is not int or version < 1:
        raise CorruptionError("the catalog's format record is damaged: it has no valid version")
    if version > LAYOUT_VERSION:
        raise IncompatibleFormatError(
            f"written by a newer Senorita (layout version {version}; this build reads up to "
            f"{LAYOUT_VERSION})"
        )


def new_collection_meta(tree: TreeId, key: str = DEFAULT_KEY) -> dict[str, Any]:
    options = {} if key == DEFAULT_KEY else {"key": key}
    return {"tree": tree, "created": _now(), "options": options, "indexes": []}
