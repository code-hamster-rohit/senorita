"""Migrations: changes to a database that go with a new version of the program
(M5 design, section 10).

::

    MIGRATIONS = [
        Migration(1, "unique e-mail", lambda db: db["users"].create_index("email", unique=True)),
        Migration(2, "status of old orders", set_status, transaction=True),
    ]

    with senorita.open_cluster("./data", create=True) as cluster:
        cluster["shop"].migrate(MIGRATIONS)

Each one runs once per database, in the order of their versions, and the
database remembers it. Run this at every start: if nothing is new, it costs one
read.
"""

from __future__ import annotations

import datetime as _dt
import inspect
import logging
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from time import monotonic
from typing import TYPE_CHECKING, Any

from .. import _logs as logs
from ..errors import InvalidOperation, ValidationError, shown
from . import _catalog
from ._functions import ATTEMPTS

if TYPE_CHECKING:
    from .database import Database
    from .transaction import Transaction

__all__ = ["AppliedMigration", "Migration"]


@dataclass(frozen=True, slots=True)
class Migration:
    """One change. ``up`` gets the database and changes it.

    With ``transaction=True`` everything that ``up`` does commits together with
    the note that it was done, so it happens exactly once. If somebody else
    changes the same records meanwhile, nothing of it is kept, and ``up`` runs
    again. Building indexes is not possible in a transaction, and a transaction
    holds at most ``max_write_set``. Without it, a crash in between runs ``up``
    again: write it so that this does no harm.

    With ``senorita.open_async()``, ``up`` may be an ``async def``.
    """

    #: Its place in the order: 1 or more, and higher than all that were
    #: applied before it.
    version: int
    #: What it does, in a few words. The database remembers it.
    name: str
    #: Gets the :class:`Database` and changes it.
    up: Callable[[Any], Any]
    #: Whether all of it happens in one transaction.
    transaction: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.version, bool) or not isinstance(self.version, int) or self.version < 1:
            raise ValidationError("the version of a migration must be a positive int")
        if not isinstance(self.name, str) or not self.name or len(self.name) > 200:
            raise ValidationError("the name of a migration must be a text of 1 to 200 characters")
        if not callable(self.up):
            raise ValidationError(f"migration {self.version}: up must be a function")


@dataclass(frozen=True, slots=True)
class AppliedMigration:
    """A migration that a database remembers."""

    #: Its version.
    version: int
    #: Its name.
    name: str
    #: When it was applied.
    applied: _dt.datetime


class _Run:
    """Migrations of a database that are being applied."""

    __slots__ = ("lock", "over")

    def __init__(self, lock: threading.Lock) -> None:
        self.lock = lock
        self.over = False


#: Those that the running code is a part of.
_runs: ContextVar[tuple[_Run, ...]] = ContextVar("senorita_migrations", default=())


@contextmanager
def _one_at_a_time(db: Database) -> Iterator[None]:
    """Wait until no other thread applies migrations to ``db``. One that is started
    from within them would wait for ever."""
    lock = db.cluster._migrating.setdefault(db.name, threading.Lock())
    if any(run.lock is lock and not run.over for run in _runs.get()):
        raise InvalidOperation(
            f"the migrations of {shown(db.name)} are being applied: one of them cannot start others"
        )
    with lock:
        run = _Run(lock)
        token = _runs.set((*_runs.get(), run))
        try:
            yield
        finally:
            run.over = True  # tasks that were started meanwhile may still have it
            _runs.reset(token)


def applied(db: Database) -> list[AppliedMigration]:
    with db._ctx._read() as view:
        return [
            AppliedMigration(int(m["version"]), m["name"], m["applied"])
            for m in _catalog.list_migrations(view, db.name)
        ]


def pending(db: Database, migrations: Sequence[Migration]) -> list[Migration]:
    """Those that were not applied yet, in order. Raises if the list does not
    fit what was."""
    for item in migrations:
        if not isinstance(item, Migration):
            raise ValidationError("migrate() needs a list of Migration objects")
    if db._ctx._in_transaction:
        raise InvalidOperation("migrations cannot run inside a transaction")
    ordered = sorted(migrations, key=lambda m: m.version)
    by_version = {m.version: m for m in ordered}
    if len(by_version) != len(ordered):
        raise ValidationError("two migrations have the same version")
    done = applied(db)
    for old in done:
        new = by_version.get(old.version)
        if new is None or new.name != old.name:
            has = "is not in the list" if new is None else f"is called {shown(new.name)} there"
            raise InvalidOperation(
                f"migration {old.version} ({shown(old.name)}) was applied to {shown(db.name)} on "
                f"{old.applied:%Y-%m-%d}, but {has}: the program and the data do not belong "
                "together"
            )
    last = max((old.version for old in done), default=0)
    versions = {old.version for old in done}
    todo = [m for m in ordered if m.version not in versions]
    if todo and todo[0].version < last:
        raise InvalidOperation(
            f"migration {todo[0].version} is new, but {last} was already applied to "
            f"{shown(db.name)}: give new ones higher versions"
        )
    return todo


def record(db: Database, migration: Migration) -> None:
    """Remember that ``migration`` was applied."""

    def op(view: Any, batch: Any) -> None:
        if _catalog.get_db(view, db.name) is None:
            _catalog.put_db(batch, db.name)
        _catalog.put_migration(batch, db.name, migration.version, migration.name)

    db._ctx._write(op)


def finished(db: Database, migration: Migration, seconds: float) -> AppliedMigration:
    logs.log(
        logging.INFO,
        "migration",
        f"applied migration {migration.version} ({shown(migration.name)}) to {db.name}",
        database=db.name,
        version=migration.version,
        name=migration.name,
        seconds=round(seconds, 3),
    )
    return AppliedMigration(migration.version, migration.name, _dt.datetime.now(_dt.UTC))


Call = Callable[[Callable[[Any], Any], "Database"], Any]


def _call(up: Callable[[Any], Any], db: Database) -> Any:
    return up(db)


def migrate(
    db: Database, migrations: Sequence[Migration], call: Call = _call
) -> list[AppliedMigration]:
    """``Database.migrate()``. ``call`` runs the function of a migration."""
    out = []
    with _one_at_a_time(db):  # of two that start at once, the second finds nothing to do
        for migration in pending(db, migrations):
            start = monotonic()
            if migration.transaction:
                db.cluster._transact(partial(_in_transaction, db.name, migration, call), ATTEMPTS)
            else:
                _apply(migration, db, call)
                record(db, migration)
            out.append(finished(db, migration, monotonic() - start))
    return out


def _in_transaction(name: str, migration: Migration, call: Call, txn: Transaction) -> None:
    db = txn[name]
    _apply(migration, db, call)
    record(db, migration)


def _apply(migration: Migration, db: Database, call: Call) -> None:
    result = call(migration.up, db)
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        # Nobody would await it, and it would count as applied.
        raise ValidationError(
            f"migration {migration.version} is asynchronous: its up must be an async def, and the "
            "cluster opened with senorita.open_async()"
        )
