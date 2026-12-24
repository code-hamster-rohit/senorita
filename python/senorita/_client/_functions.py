"""Functions that change the database: what ``@db.transaction``,
``@db.products.update`` and ``@db.products.rule`` make of the function below them
(M7 design, step 7b)::

    @db.products.update
    def sell(product, pieces):
        product.stock -= pieces
        db.orders.add(product=product.name, pieces=pieces)

    sell("Desk lamp", 2)

Such a function runs in a transaction, which is committed when it returns. While
it runs, every operation of its thread on this cluster belongs to the transaction,
whichever handle it uses: ``Database._ctx`` asks here for the context. After a
conflict the function runs again.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import functools
import inspect
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from threading import get_ident
from time import monotonic
from types import CoroutineType
from typing import TYPE_CHECKING, Any, TypeVar

from .._codec import decode_record
from .._keys import encode_key
from .._query import Condition
from .._query.limits import Budget
from .._query.text import Template
from .._query.update import key_stays
from ..errors import InvalidOperation, NotFound, SenoritaError, ValidationError, shown
from ..storage import CHUNK_BYTES, Snapshot, WriteBatch
from .records import Draft, Record, plain
from .selection import Records, Selection

if TYPE_CHECKING:
    from ._planner import Match
    from .cluster import Cluster
    from .collection import Collection
    from .database import Database
    from .transaction import Context, Operation, Transaction

__all__ = [
    "Rules",
    "changing",
    "context_of",
    "in_transaction",
    "obey",
    "rules_of",
    "running",
    "with_rule",
]

T = TypeVar("T")

#: How often a function runs, conflict after conflict: at first together with
#: others, then alone.
_ATTEMPTS = 10
#: Changed records that are stored together. Big ones end a group early.
_GROUP = 64

#: What ``@db.<collection>.rule`` checks in one collection.
Rules = list[Callable[[Record], Any]]


# --- the transaction that a function runs in ----------------------------------------------


class _Running:
    """A function that runs now, for the operations it makes."""

    __slots__ = ("cluster", "context", "outer", "over", "task", "thread")

    def __init__(self, cluster: Cluster, context: _Joined | _ReadOnly) -> None:
        self.cluster = cluster
        self.context = context
        # Whoever began it. Tasks get a copy of the context variable below, and
        # so do new threads on free-threaded Python: neither takes part.
        self.thread = get_ident()
        self.task = _task()
        #: The function that called it.
        self.outer = running.get()
        #: It has returned. A copy of the context variable may still have it.
        self.over = False


running: ContextVar[_Running | None] = ContextVar("senorita_running", default=None)


def _task() -> object | None:
    loop = asyncio._get_running_loop()
    return None if loop is None else asyncio.current_task(loop)


def context_of(cluster: Cluster, own: Context) -> Context:
    """Where an operation goes that this thread makes now, on a handle whose
    context is ``own``."""
    found = running.get()
    while found is not None:
        if (
            found.cluster is cluster
            and not found.over
            and found.thread == get_ident()
            and found.task is _task()
        ):
            context = found.context
            # Handles of a transaction that somebody began by hand stay in it.
            return context if own is cluster._auto or own is context.own else own
        found = found.outer
    return own


class _Joined:
    """The transaction of a function, for the operations that it makes."""

    __slots__ = ("changes", "own")
    _in_transaction = True

    def __init__(self, own: Transaction) -> None:
        self.own = own
        #: Records that the function has changed and that are not stored yet: the
        #: next operation has to find them stored.
        self.changes: _Changes | None = None

    def store(self) -> None:
        if self.changes is not None:
            self.changes.store()

    def _now(self) -> _dt.datetime:
        return self.own._now()

    def _read(self) -> Snapshot:
        self.store()
        return self.own._read()

    def _write(self, op: Operation[T]) -> T:
        self.store()
        return self.own._write(op)

    def _committed(self, view: Snapshot) -> Snapshot:
        return self.own._committed(view)


class _ReadOnly:
    """For a rule: it may read, and sees what the operation sees that it checks."""

    __slots__ = ("own",)

    def __init__(self, own: Context) -> None:
        self.own = own

    @property
    def _in_transaction(self) -> bool:
        return self.own._in_transaction

    def _now(self) -> _dt.datetime:
        return self.own._now()

    def _read(self) -> Snapshot:
        return self.own._read()

    def _write(self, op: Operation[T]) -> T:
        raise InvalidOperation(
            "a rule only looks at a record. It can read other records, but not change any"
        )

    def _committed(self, view: Snapshot) -> Snapshot:
        return self.own._committed(view)


def _run_in[T](cluster: Cluster, context: _Joined | _ReadOnly, work: Callable[[], T]) -> T:
    """``work()``, whose operations go to ``context``."""
    entry = _Running(cluster, context)
    token = running.set(entry)
    try:
        return work()
    finally:
        entry.over = True
        running.reset(token)


def transact[T](database: Database, work: Callable[[_Joined], T]) -> T:
    """``work`` in the transaction that this thread is in already. An error then
    undoes what ``work`` has written, and nothing else. Without one, ``work``
    gets a transaction, which is committed, and runs again after a conflict."""
    cluster = database._cluster
    own = database._own
    context = database._ctx
    if isinstance(context, _Joined):
        context.store()
        return _part_of(context.own, lambda: _with_changes(context, work))
    if isinstance(context, _ReadOnly):
        raise InvalidOperation("a rule only looks at a record, and this function may change some")
    if own is not cluster._auto:  # a transaction that somebody began by hand
        by_hand = _Joined(own)  # type: ignore[arg-type]
        return _part_of(by_hand.own, lambda: _run_in(cluster, by_hand, lambda: work(by_hand)))

    def begin(txn: Transaction) -> T:
        joined = _Joined(txn)
        return _run_in(cluster, joined, lambda: work(joined))

    return cluster._transact(begin, _ATTEMPTS)


def _part_of[T](txn: Transaction, work: Callable[[], T]) -> T:
    """``work()``, all of it or nothing, within a transaction that goes on."""
    saved = txn._save()
    try:
        return work()
    except BaseException:
        txn._undo(saved)
        raise


def _with_changes[T](context: _Joined, work: Callable[[_Joined], T]) -> T:
    """``work``, called by a function that goes on changing records after it."""
    outer = context.changes
    try:
        return work(context)
    finally:
        context.changes = outer


# --- @db.transaction ----------------------------------------------------------------------


_TRANSACTION = "@db.transaction"


def in_transaction[**P, R](database: Database, function: Callable[P, R]) -> Callable[P, R]:
    _check(function, _TRANSACTION)

    @functools.wraps(function)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        return transact(database, lambda _: _done(function(*args, **kwargs), function))

    return run


def _name_of(function: Callable[..., Any]) -> str:
    return getattr(function, "__name__", type(function).__name__)


def _check(function: object, line: str) -> None:
    """Whether ``function`` can stand below ``line``."""
    if not callable(function) or isinstance(function, type):
        block = ". (For a with block, use db.cluster.transaction().)"
        raise ValidationError(
            f"{line} stands in the line above a function, without brackets behind it"
            f"{block if line == _TRANSACTION else ''}"
        )
    if inspect.iscoroutinefunction(function) or inspect.isasyncgenfunction(function):
        raise ValidationError(
            f"{shown(_name_of(function))} is an async function. For these, begin with: "
            "from senorita.asyncio import db"
        )
    if inspect.isgeneratorfunction(function):
        raise ValidationError(
            f"{shown(_name_of(function))} is a generator, which goes on after the transaction is "
            "over. Return a list instead"
        )


def _done[T](result: T, function: Callable[..., Any]) -> T:
    """``result`` of a function, unless it has yet to do its work."""
    if isinstance(result, CoroutineType):
        result.close()
        raise InvalidOperation(
            f"{shown(_name_of(function))} gave back a coroutine, whose work would come after the "
            "transaction. For async functions, begin with: from senorita.asyncio import db"
        )
    return result


# --- @db.<collection>.update --------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Found:
    """The records that a function was called for."""

    selection: Selection | None
    #: The key of the only one, if there is no selection.
    key: Any = None

    @classmethod
    def of(cls, coll: Collection, what: Any, function: Callable[..., Any]) -> _Found:
        """``what``: a condition, a selection, a key, or a record that has one."""
        if isinstance(what, (Template, Condition)):
            what = coll.where(what)
        if not isinstance(what, Records):
            return cls(None, what)
        found = what._selected()
        other = found._collection
        if other.database.cluster is not coll.database.cluster or other.full_name != coll.full_name:
            raise ValidationError(
                f"{shown(_name_of(function))} changes records of {coll.name}, and got a selection "
                f"of {other.name}"
            )
        if not found._changeable:
            name = f"db.{coll.name}"
            raise ValidationError(
                f"this would change every record of {coll.name}. Say which ones with "
                f"{name}.where(...), or {name}.all() if you mean every one"
            )
        return cls(found)

    def details(self, coll: Collection) -> dict[str, Any]:
        """For the log of slow operations."""
        if self.selection is None:
            return {"filter": {coll._key: self.key}}
        order = self.selection._order
        sort = None if order is None else {".".join(parts): way for parts, way in order}
        return {"filter": self.selection._spec(), "sort": sort}

    def matches(self, coll: Collection, view: Snapshot, budget: Budget) -> Iterator[Match]:
        found = self.selection
        if found is not None:
            if found._limit == 0:
                return iter(())
            query = coll._query(found._spec(), found._order, found._limit, found._skip)
            return query(view, budget)
        layout = coll._layout(view)
        if layout is None:
            return iter(())
        name, key = layout.key, self.key
        if isinstance(key, Mapping):  # a record
            if name not in key:
                raise ValidationError(
                    f"this record has no field {shown(name)}, which is the key of {coll.name}"
                )
            key = key[name]
        return coll._with_key(key, name)(view, budget)


def _missing(coll: Collection, key: object) -> NotFound:
    hint = ""
    if isinstance(key, str) and any(sign in key for sign in ("<", ">", "==", " in ")):
        hint = '. (For a condition, put a t before the quotes: t"price < {limit}")'
    return NotFound(f"{coll.name} has no record with this key{hint}")


def changing(collection: Collection, function: Callable[..., Any]) -> Callable[..., Any]:
    _check(function, f"@db.{collection.name}.update")
    nothing = object()

    @functools.wraps(function)
    def run(what: Any = nothing, /, *args: Any, **kwargs: Any) -> Any:
        if what is nothing:
            what = _first_by_name(function, kwargs)
        found = _Found.of(collection, what, function)
        budget = collection._budget(None)
        budget.start()
        error: Exception | None = None
        try:
            return transact(
                collection._db,
                lambda context: _through(
                    collection, found, context, budget, function, args, kwargs
                ),
            )
        except Exception as exc:
            error = exc if isinstance(exc, SenoritaError) else None  # the function's own
            raise
        finally:
            took = int((monotonic() - budget.began) * 1e9)
            details = {**found.details(collection), "function": _name_of(function)}
            metrics = collection._db.cluster._metrics
            metrics.finish("update", took, error, collection, budget, details)

    return run


def _first_by_name(function: Callable[..., Any], values: dict[str, Any]) -> Any:
    """The record of ``sell(product="Desk lamp", pieces=2)``."""
    name = next(iter(inspect.signature(function).parameters), None)
    if name in values:
        return values.pop(name)
    raise ValidationError(
        f"{_name_of(function)}() needs a record first: its key, or a condition for several. "
        "What the function itself takes comes after it"
    )


def _through(
    coll: Collection,
    found: _Found,
    context: _Joined,
    budget: Budget,
    function: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """Call ``function`` with every record of ``found``, and store its changes."""
    txn = context.own
    count = 0
    result: Any = None
    with txn._read() as view:  # later changes are not in it, and nothing is found twice
        layout = coll._layout(view)
        changes = context.changes = _Changes(coll, context, layout)
        for pk, raw, doc in found.matches(coll, view, budget):
            assert layout is not None
            # As it is by now: the function may have changed it for one before.
            now = txn._newest(layout.tree, pk, raw)
            if now is None:
                continue
            if now is not raw:
                raw, doc = now, decode_record(now)
            draft = Draft(doc)
            began = monotonic()
            result = _done(function(draft, *args, **kwargs), function)
            took = monotonic() - began  # which does not count
            budget.deadline += took
            budget.began += took
            stored = changes.take(pk, raw, doc, draft)
            count += 1
            if found.selection is None:
                if stored is raw:
                    # The function has decided something by this record.
                    txn._depend_on(layout.tree, pk)
                if result is draft:  # a change to it would come too late
                    result = Record(plain(draft) if stored is None else decode_record(stored))
        changes.store()
    context.changes = None
    if found.selection is not None:
        return count
    if not count:
        raise _missing(coll, found.key)
    return result


class _Changes:
    """The records of one collection that a function has changed. They are stored
    in groups, which is faster, but before the function's next operation, which
    has to see them."""

    __slots__ = ("_coll", "_context", "_key", "_records", "_rules", "_size", "_tree")

    def __init__(self, coll: Collection, context: _Joined, layout: Any) -> None:
        self._coll = coll
        self._context = context
        if layout is not None:
            self._tree = layout.tree
            self._key = layout.key
        self._rules = rules_of(coll)
        self._records: list[tuple[bytes, bytes, bytes, dict[str, Any]]] = []
        self._size = 0

    def take(self, pk: bytes, raw: bytes, doc: dict[str, Any], draft: Draft) -> bytes | None:
        """What to store after a call of the function, which got ``draft`` of ``doc``:
        ``raw`` itself if it changed nothing, and ``None`` if it has deleted the
        record."""
        now = self._context.own._newest(self._tree, pk, raw)
        if now is None:
            return None  # it stays deleted
        coll, key = self._coll, self._key
        new = plain(draft)
        if key not in new or new[key] is not doc[key]:
            if key not in new or encode_key(new[key], coll._naive) != pk:
                raise ValidationError(key_stays(key))
            new[key] = doc[key]  # 1.0 is the key 1
        new_raw = coll._encode(new)
        if new_raw == raw:
            return raw if now is raw else now
        if now != raw:
            raise InvalidOperation(
                f"the function has changed the record that it was given, and also stored another "
                f"version of it in {coll.name}. One would overwrite the other: do only one of "
                "the two"
            )
        if self._rules:
            obey(coll, self._rules, (new_raw,))
        self._records.append((pk, raw, new_raw, new))
        self._size += len(new_raw)
        if len(self._records) >= _GROUP or self._size >= CHUNK_BYTES:
            self.store()
        return new_raw

    def store(self) -> None:
        """Store what was taken so far."""
        if not self._records:
            return
        records, self._records, self._size = self._records, [], 0
        coll = self._coll

        def op(view: Snapshot, batch: WriteBatch) -> None:
            layout = coll._layout(view)
            assert layout is not None
            writer, finished_meta = coll._index_writer(view, batch, layout)
            for pk, raw, new_raw, new in records:
                batch.put(layout.tree, pk, new_raw)
                if writer.active:
                    writer.change(pk, decode_record(raw), new)
            coll._store_meta(batch, finished_meta())

        self._context.own._write(op)


# --- @db.<collection>.rule ----------------------------------------------------------------


def with_rule[R: Callable[..., Any]](collection: Collection, function: R) -> R:
    _check(function, f"@db.{collection.name}.rule")
    name = _name_of(function)
    if not name.isidentifier():  # a lambda
        raise ValidationError(
            "a rule needs a name, because that is what an error says: "
            "def stock_must_not_be_negative(product): ..."
        )
    rules = collection._db._all_rules().setdefault(collection.name, [])
    rules[:] = [*(old for old in rules if not _defined_again(old, function)), function]
    return function


def _defined_again(old: object, new: object) -> bool:
    """Whether ``new`` is a newer version of the function ``old``, as at a prompt or
    in a notebook. (A function that makes rules makes all of them of one code.)"""
    names = ("__module__", "__qualname__")
    if any(getattr(old, name, None) != getattr(new, name, None) for name in names):
        return False
    return getattr(old, "__code__", None) is not getattr(new, "__code__", None)


def rules_of(coll: Collection) -> Rules | None:
    """The rules for what is stored in ``coll``, if it has any."""
    by_name = coll._db._cluster._rules.get(coll._db._name)
    return None if by_name is None else by_name.get(coll._name)


def obey(coll: Collection, rules: Rules, raws: Iterable[bytes]) -> None:
    """Raise if one of ``rules`` refuses one of these records, which are about to
    be stored."""

    def check() -> None:
        for raw in raws:
            record = Record(decode_record(raw))
            for rule in tuple(rules):
                _ask(rule, record, coll)

    _run_in(coll._db._cluster, _ReadOnly(coll._ctx), check)


def _ask(rule: Callable[[Record], Any], record: Record, coll: Collection) -> None:
    refused = f"{coll.name}: {_name_of(rule).replace('_', ' ').strip()}"
    try:
        answer = _done(rule(record), rule)
        if answer is None or answer:
            return
    except AttributeError as error:
        if isinstance(error.obj, Record):  # the record lacks what the rule is about
            raise ValidationError(f"{refused} ({error})") from error
        raise
    raise ValidationError(refused)
