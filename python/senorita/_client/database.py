"""Database: a namespace of collections."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, ParamSpec, Self, TypeVar

from .._codec import check_field_name
from .._names import validate_collection_name, validate_database_name
from ..errors import (
    AlreadyExistsError,
    CollectionNotFound,
    DatabaseNotFound,
    SenoritaError,
    ValidationError,
    shown,
)
from ..storage import Snapshot, WriteBatch
from . import _catalog
from . import migrations as _migrations
from ._functions import Rules, context_of, in_transaction, running
from .collection import Collection
from .migrations import AppliedMigration, Migration

if TYPE_CHECKING:
    from .cluster import Cluster
    from .transaction import Context

__all__ = ["Database"]

P = ParamSpec("P")
R = TypeVar("R")


class Database:
    """A database: ``senorita.db``, ``senorita.open("data")``, or ``cluster["shop"]``.
    Its collection ``products`` is ``db.products``, or ``db["products"]``, which works
    for every name, also for one that this class uses itself, such as ``name`` or
    ``stats``.

    It is only a handle, and all threads can share it. One that comes from a
    transaction works in that transaction. Any other commits every operation on
    its own.

    What concerns the files as a whole, such as backups, checks and
    transactions, is in its :attr:`cluster`: ``db.cluster.backup("E:/backups")``.
    """

    def __init__(self, cluster: Cluster, name: str, context: Context | None = None) -> None:
        self._cluster = cluster
        self._name = name
        #: The cluster's, or the transaction that this handle comes from.
        self._own: Context = context if context is not None else cluster._auto

    @property
    def _ctx(self) -> Context:
        """Where an operation reads and writes: in the function that it is called
        in, if that is a transaction."""
        return self._own if running.get() is None else context_of(self._cluster, self._own)

    def _all_rules(self) -> dict[str, Rules]:
        return self._cluster._rules.setdefault(self._name, {})

    @property
    def name(self) -> str:
        """The database's name."""
        return self._name

    @property
    def cluster(self) -> Cluster:
        """The cluster that it belongs to."""
        return self._cluster

    def collection(self, name: str) -> Collection:
        """A handle to a collection. It is created on first write if it does not exist."""
        return Collection(self, validate_collection_name(name))

    def __getitem__(self, name: str) -> Collection:
        return self.collection(name)

    def __getattr__(self, name: str) -> Collection:
        if name.startswith("_"):  # Python and tools ask for such names
            raise AttributeError(
                f"a database has no attribute {shown(name)}. A collection whose name starts "
                "with _ needs brackets: database[name]"
            )
        try:
            collection = self.collection(name)
        except ValidationError as error:
            raise AttributeError(str(error)) from None
        self.__dict__[name] = collection  # from now on, Python finds it by itself
        return collection

    def __dir__(self) -> list[str]:
        names: list[str] = []
        with contextlib.suppress(SenoritaError):
            names = [name for name in self.list_collections() if name.isidentifier()]
        return [*{*super().__dir__(), *names}]

    def close(self) -> None:
        """Close the database, and with it the cluster that it belongs to. From then
        on its operations raise ``InvalidOperation``. (``senorita.db`` opens again
        instead.)"""
        self._cluster.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def exists(self) -> bool:
        """Whether the database exists. Making a handle does not create it."""
        with self._ctx._read() as view:
            return _catalog.get_db(view, self._name) is not None

    def list_collections(self) -> list[str]:
        """The names of its collections, in order."""
        with self._ctx._read() as view:
            return [m["name"] for m in _catalog.list_colls(view, self._name)]

    def create_collection(
        self, name: str, *, key: str | None = None, exist_ok: bool = False
    ) -> Collection:
        """Create an empty collection. The first write to it would do so, too.

        ``key`` is the field that identifies a record, ``_id`` if nothing is
        said. No two records can have the same value there, and it never
        changes. A record without it is refused, with two exceptions: ``_id``
        gets a UUID, and ``id`` a short text (see ``senorita.new_id()``).

        Raises ``AlreadyExistsError`` if the collection exists, unless
        ``exist_ok``, or if it has another ``key``, which cannot be changed.
        """
        coll = self.collection(name)
        if key is not None:
            check_field_name(key)

        def op(view: Snapshot, batch: WriteBatch) -> None:
            meta = _catalog.get_coll(view, self._name, name)
            if meta is None:
                self._cluster._ensure_collection(
                    view, batch, self._name, name, key or _catalog.DEFAULT_KEY
                )
                return
            if not exist_ok:
                raise AlreadyExistsError(f"collection {self._name}.{name} already exists")
            has = _catalog.key_of(meta)
            if key is not None and has != key:
                raise AlreadyExistsError(
                    f"collection {self._name}.{name} exists with the key {shown(has)}, "
                    f"not {shown(key)}"
                )

        self._ctx._write(op)
        return coll

    def drop_collection(self, name: str) -> bool:
        """Drop a collection and its records. Returns False if it did not exist."""
        validate_collection_name(name)

        def op(view: Snapshot, batch: WriteBatch) -> bool:
            meta = _catalog.get_coll(view, self._name, name)
            if meta is None:
                return False
            _catalog.drop_coll(view, batch, self._name, meta)
            return True

        return self._ctx._write(op)

    def drop(self) -> bool:
        """Drop this database and all its collections. False if it did not exist."""
        return self._ctx._write(lambda view, batch: _catalog.drop_db(view, batch, self._name))

    def rename(self, new_name: str) -> Database:
        """Rename this database. Returns a handle with the new name.

        ``senorita.db`` is the database whose name the setup file says, so change
        the name there, too.
        """
        validate_database_name(new_name)

        def op(view: Snapshot, batch: WriteBatch) -> None:
            meta = _catalog.get_db(view, self._name)
            if meta is None:
                raise DatabaseNotFound(f"database {shown(self._name)} does not exist")
            if _catalog.get_db(view, new_name) is not None:
                raise AlreadyExistsError(f"database {shown(new_name)} already exists")
            for coll in _catalog.list_colls(view, self._name):
                _catalog.delete_coll(batch, self._name, coll["name"])
                _catalog.put_coll(batch, new_name, coll["name"], coll)
            for done in _catalog.list_migrations(view, self._name):
                _catalog.delete_migration(batch, self._name, done["version"])
                _catalog.put_migration(
                    batch, new_name, done["version"], done["name"], done["applied"]
                )
            _catalog.delete_db(batch, self._name)
            _catalog.put_db(batch, new_name, meta)

        self._ctx._write(op)
        return Database(self._cluster, new_name, self._own)

    def _rename_collection(self, old: str, new: str) -> Collection:
        validate_collection_name(new)

        def op(view: Snapshot, batch: WriteBatch) -> None:
            meta = _catalog.get_coll(view, self._name, old)
            if meta is None:
                raise CollectionNotFound(f"collection {self._name}.{old} does not exist")
            if _catalog.get_coll(view, self._name, new) is not None:
                raise AlreadyExistsError(f"collection {self._name}.{new} already exists")
            _catalog.delete_coll(batch, self._name, old)
            _catalog.put_coll(batch, self._name, new, meta)

        self._ctx._write(op)
        return Collection(self, new)

    def transaction(self, function: Callable[P, R] = ..., /) -> Callable[P, R]:  # type: ignore[assignment]
        """For the line above a function whose changes belong together: all of them
        are stored, or none if there is an error::

            @db.transaction
            def transfer(sender, receiver, amount):
                db.accounts.where(name=sender).update(t"balance -= {amount}")
                db.accounts.where(name=receiver).update(t"balance += {amount}")


            transfer("Asha", "Ravi", 200)

        In the function, everything that is done with ``db`` belongs to the
        transaction, also in the functions that it calls. It reads the database as
        it was at the beginning, with its own changes. A thread that it starts does
        not take part.

        If somebody else has changed the same records in the meantime, the function
        runs again. So it should do nothing outside of the database that must not
        happen twice, such as sending a mail: do that after it. For a change that
        begins with a record, ``@db.<collection>.update`` is simpler (see
        :meth:`Collection.update`).

        (``cluster.transaction()`` is for a ``with`` block.)
        """
        return in_transaction(self, function)

    def migrate(self, migrations: Sequence[Migration]) -> list[AppliedMigration]:
        """Apply the ``migrations`` that this database has not had yet, by version,
        and return those (see :class:`~senorita.Migration`).

        Pass the whole list at every start of the program. If one that was
        applied is missing or has another name, this raises
        ``InvalidOperation`` and changes nothing.
        """
        return _migrations.migrate(self, migrations)

    def migrations(self) -> list[AppliedMigration]:
        """The migrations that were applied, by version."""
        return _migrations.applied(self)

    def stats(self) -> dict[str, Any]:
        """How many ``collections`` and ``records`` it has. This counts every
        record."""
        with self._ctx._read() as view:
            colls = _catalog.list_colls(view, self._name)
            return {
                "name": self._name,
                "collections": len(colls),
                "records": sum(view.count(m["tree"]) for m in colls),
            }

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Database)
            and other._cluster is self._cluster
            and other._name == self._name
            and other._own is self._own
        )

    def __hash__(self) -> int:
        return hash((id(self._cluster), self._name))

    def __repr__(self) -> str:
        where = " in a transaction" if self._ctx._in_transaction else ""
        return f"<Database {self._name!r}{where}>"
