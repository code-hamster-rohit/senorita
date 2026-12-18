"""The system catalog: databases and collections, stored in tree 0 of the engine.

Because the catalog is an ordinary tree, catalog changes travel in the same
atomic write batch as the data they describe (readme section 7.2).

Keys (tuple encodings, so they sort like tuples)::

    ("db", <db>)              -> {"name", "created"}
    ("coll", <db>, <coll>)    -> {"name", "tree", "created", "options", "indexes"}
    ("meta", "next_tree")     -> {"value"}
    ("meta", "backup")        -> {"time", "history", "to", "ids"}: the last backup
    ("migration", <db>, <n>)  -> {"version", "name", "applied"}
"""

from __future__ import annotations

import datetime as _dt
from typing import Any

from ..codec import decode_record, encode_record
from ..keys import tuple_key
from ..storage import Snapshot, TreeId, WriteBatch

CATALOG_TREE: TreeId = 0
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
    raw = view.get(CATALOG_TREE, tuple_key("coll", db, coll))
    return None if raw is None else decode_record(raw)


def list_colls(view: Snapshot, db: str) -> list[dict[str, Any]]:
    return _scan_prefix(view, tuple_key("coll", db))


def put_db(batch: WriteBatch, db: str, meta: dict[str, Any] | None = None) -> None:
    meta = meta or {"name": db, "created": _now()}
    batch.put(CATALOG_TREE, tuple_key("db", db), _encode({**meta, "name": db}))


def delete_db(batch: WriteBatch, db: str) -> None:
    batch.delete(CATALOG_TREE, tuple_key("db", db))


def put_coll(batch: WriteBatch, db: str, coll: str, meta: dict[str, Any]) -> None:
    batch.put(CATALOG_TREE, tuple_key("coll", db, coll), _encode({**meta, "name": coll}))


def delete_coll(batch: WriteBatch, db: str, coll: str) -> None:
    batch.delete(CATALOG_TREE, tuple_key("coll", db, coll))


def check_coll(batch: WriteBatch, db: str, coll: str) -> None:
    """Make ``batch`` conflict with any change to the collection's metadata
    since its snapshot (an index added, dropped or finished, a rename...), so
    a write is never based on metadata that changed under it."""
    batch.check(CATALOG_TREE, tuple_key("coll", db, coll))


def drop_db(view: Snapshot, batch: WriteBatch, db: str) -> bool:
    """Drop a database, its collections and their indexes. False if it does not exist."""
    if get_db(view, db) is None:
        return False
    for meta in list_colls(view, db):
        batch.drop_tree(meta["tree"])
        for index in meta.get("indexes", []):
            batch.drop_tree(index["tree"])
        delete_coll(batch, db, meta["name"])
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
    """Reserve a new tree id. Call at most once per batch (ids are never reused)."""
    raw = view.get(CATALOG_TREE, _NEXT_TREE_KEY)
    tree = 1 if raw is None else int(decode_record(raw)["value"])
    batch.put(CATALOG_TREE, _NEXT_TREE_KEY, _encode({"value": tree + 1}))
    return tree


def new_collection_meta(tree: TreeId) -> dict[str, Any]:
    return {"tree": tree, "created": _now(), "options": {}, "indexes": []}
