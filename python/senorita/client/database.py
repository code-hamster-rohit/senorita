"""Database: a namespace of collections."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..errors import AlreadyExistsError, CollectionNotFound, DatabaseNotFound
from ..names import validate_collection_name, validate_database_name
from ..storage import WriteBatch
from . import _catalog
from .collection import Collection

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["Database"]


class Database:
    """A handle to a database. Cheap to create; it holds no state besides its name."""

    def __init__(self, cluster: Cluster, name: str) -> None:
        self._cluster = cluster
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    @property
    def cluster(self) -> Cluster:
        return self._cluster

    def collection(self, name: str) -> Collection:
        """A handle to a collection. It is created on first write if it does not exist."""
        return Collection(self, validate_collection_name(name))

    def __getitem__(self, name: str) -> Collection:
        return self.collection(name)

    def exists(self) -> bool:
        with self._cluster._snapshot() as snapshot:
            return _catalog.get_db(snapshot, self._name) is not None

    def list_collections(self) -> list[str]:
        with self._cluster._snapshot() as snapshot:
            return [m["name"] for m in _catalog.list_colls(snapshot, self._name)]

    def create_collection(self, name: str, *, exist_ok: bool = False) -> Collection:
        coll = self.collection(name)
        cluster = self._cluster
        with cluster._writing() as view:
            if _catalog.get_coll(view, self._name, name) is not None:
                if exist_ok:
                    return coll
                raise AlreadyExistsError(f"collection {self._name}.{name} already exists")
            batch = WriteBatch()
            cluster._ensure_collection(view, batch, self._name, name)
            cluster._commit(batch, view)
        return coll

    def drop_collection(self, name: str) -> bool:
        """Drop a collection and its records. Returns False if it did not exist."""
        validate_collection_name(name)
        cluster = self._cluster
        with cluster._writing() as view:
            meta = _catalog.get_coll(view, self._name, name)
            if meta is None:
                return False
            batch = WriteBatch()
            batch.drop_tree(meta["tree"])
            for index in meta.get("indexes", []):
                batch.drop_tree(index["tree"])
            _catalog.delete_coll(batch, self._name, name)
            cluster._commit(batch, view)
            return True

    def drop(self) -> bool:
        return self._cluster.drop_database(self._name)

    def rename(self, new_name: str) -> Database:
        """Rename this database. Returns a handle with the new name."""
        validate_database_name(new_name)
        cluster = self._cluster
        with cluster._writing() as view:
            meta = _catalog.get_db(view, self._name)
            if meta is None:
                raise DatabaseNotFound(f"database {self._name!r} does not exist")
            if _catalog.get_db(view, new_name) is not None:
                raise AlreadyExistsError(f"database {new_name!r} already exists")
            batch = WriteBatch()
            for coll in _catalog.list_colls(view, self._name):
                _catalog.delete_coll(batch, self._name, coll["name"])
                _catalog.put_coll(batch, new_name, coll["name"], coll)
            _catalog.delete_db(batch, self._name)
            _catalog.put_db(batch, new_name, meta)
            cluster._commit(batch, view)
        return Database(cluster, new_name)

    def _rename_collection(self, old: str, new: str) -> Collection:
        validate_collection_name(new)
        cluster = self._cluster
        with cluster._writing() as view:
            meta = _catalog.get_coll(view, self._name, old)
            if meta is None:
                raise CollectionNotFound(f"collection {self._name}.{old} does not exist")
            if _catalog.get_coll(view, self._name, new) is not None:
                raise AlreadyExistsError(f"collection {self._name}.{new} already exists")
            batch = WriteBatch()
            _catalog.delete_coll(batch, self._name, old)
            _catalog.put_coll(batch, self._name, new, meta)
            cluster._commit(batch, view)
        return Collection(self, new)

    def stats(self) -> dict[str, Any]:
        with self._cluster._snapshot() as snapshot:
            colls = _catalog.list_colls(snapshot, self._name)
            return {
                "name": self._name,
                "collections": len(colls),
                "records": sum(snapshot.count(m["tree"]) for m in colls),
            }

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Database)
            and other._cluster is self._cluster
            and other._name == self._name
        )

    def __hash__(self) -> int:
        return hash((id(self._cluster), self._name))

    def __repr__(self) -> str:
        return f"<Database {self._name!r}>"
