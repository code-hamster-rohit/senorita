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

``_async_functions.py`` does the same for ``asyncio``, with what is here.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import functools
import inspect
import threading
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from threading import get_ident
from time import monotonic
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Concatenate, Protocol, TypeVar, overload

from .._keys import encode_key
from .._query import Condition
from .._query.limits import Budget
from .._query.text import Template
from .._query.update import key_stays
from ..errors import InvalidOperation, NotFound, SenoritaError, ValidationError, shown
from ..storage import CHUNK_BYTES, Snapshot, WriteBatch
from .records import Draft, Record, read_draft, read_record
from .selection import Records, Selection

if TYPE_CHECKING:
    from ._planner import Match
    from .cluster import Cluster
    from .collection import Collection
    from .database import Database
    from .transaction import Context, Operation, Transaction

__all__ = [
    "ATTEMPTS",
    "Changes",
    "Found",
    "Joined",
    "Owner",
    "ReadOnly",
    "Rules",
    "Running",
    "advance",
    "changing",
    "check_function",
    "context_of",
    "done",
    "first_by_name",
    "going_through",
    "identity",
    "in_transaction",
    "name_of",
    "obey",
    "on_behalf",
    "on_my_behalf",
    "rules_of",
    "running",
    "with_rule",
]

T = TypeVar("T")

#: How often a function runs, conflict after conflict: at first together with
#: others, then alone.
ATTEMPTS = 10
#: Records that are read together, and changed ones that are stored together. Big
#: ones end a group early.
_GROUP = 64
#: To compare and encode a record of this many bytes takes a while.
_BIG = 64 * 1024

#: What ``@db.<collection>.rule`` checks in one collection.
Rules = list[Callable[[Record], Any]]


# --- the transaction that a function runs in ----------------------------------------------


#: A thread, and the task that runs in it, if one does.
Owner = tuple[int, object | None]


class _Acting(threading.local):
    owner: Owner | None = None
    #: The functions that ran when that owner, a task that they have started, made the
    #: call. They may have returned since.
    starters: tuple[Running, ...] = ()


_acting = _Acting()


def identity() -> Owner:
    """Who makes a call now."""
    return _acting.owner or (get_ident(), _task())


def _task() -> object | None:
    loop = asyncio._get_running_loop()
    return None if loop is None else asyncio.current_task(loop)


def on_behalf[T](owner: Owner, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
    """``fn()`` in a thread that works for ``owner``, a task on an event loop: what
    it does belongs to the function that runs in that task."""
    before, _acting.owner = _acting.owner, owner
    try:
        return fn(*args, **kwargs)
    finally:
        _acting.owner = before


def on_my_behalf[T](fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> Callable[[], T]:
    """``fn()``, for a thread that comes to it a moment later, on behalf of whoever makes
    the call now. What is refused now is refused then, too: a write must not happen on
    its own because the function that has started its task was undone meanwhile."""
    owner, starters = identity(), []
    found = running.get()
    while found is not None:
        if found.has_started(owner):
            starters.append(found)
        found = found.outer

    def call() -> T:
        before, _acting.starters = _acting.starters, tuple(starters)
        try:
            return on_behalf(owner, fn, *args, **kwargs)
        finally:
            _acting.starters = before

    return call


class Running:
    """A function that runs now, for the operations it makes."""

    __slots__ = ("cluster", "context", "name", "outer", "owner")

    def __init__(
        self, cluster: Cluster, context: Joined | ReadOnly, name: str, owner: Owner | None = None
    ) -> None:
        self.cluster = cluster
        #: ``None`` when it has returned: a copy of the variable below may still
        #: have it then.
        self.context: Joined | ReadOnly | None = context
        self.name = name
        # Whoever began it. Tasks get a copy of the variable, and so do new
        # threads on free-threaded Python: neither takes part.
        self.owner = owner or identity()
        #: The function that called it.
        self.outer = running.get()

    def has_started(self, who: Owner) -> bool:
        """Whether ``who`` is a task that was started in this function, which still runs."""
        return self.context is not None and self.owner != who and self.owner[0] == who[0]


running: ContextVar[Running | None] = ContextVar("senorita_running", default=None)


def context_of(cluster: Cluster, own: Context) -> Context:
    """Where an operation goes that is made now, on a handle whose context is
    ``own``."""
    me = identity()
    found = running.get()
    while found is not None:
        context = found.context
        if found.cluster is cluster:
            if context is not None and found.owner == me:
                # Handles of a transaction that somebody began by hand stay in it.
                return context if own is cluster._auto or own is context.own else own
            if own is cluster._auto and (found in _acting.starters or found.has_started(me)):
                raise InvalidOperation(
                    f"this task was started in {shown(found.name)}, which is a transaction and "
                    "still runs, but a transaction belongs to one task. Let the function await "
                    "its operations one after another (not with gather() or a TaskGroup), or "
                    "start the task after it"
                )
        found = found.outer
    return own


class Joined:
    """The transaction of a function, for the operations that it makes."""

    __slots__ = ("changes", "own")
    _in_transaction = True

    def __init__(self, own: Transaction) -> None:
        self.own = own
        #: Records that the function has changed and that are not stored yet: the
        #: next operation has to find them stored.
        self.changes: Changes | None = None

    def store(self) -> None:
        if self.changes is not None:
            self.changes.store()

    def _now(self) -> _dt.datetime:
        return self.own._now()

    def _read(self) -> Snapshot:
        self.store()
        return self.own._read()

    _look = _read

    def _write(self, op: Operation[T]) -> T:
        self.store()
        return self.own._write(op)

    def _committed(self, view: Snapshot) -> Snapshot:
        return self.own._committed(view)


class ReadOnly:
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

    def _look(self) -> Snapshot:
        return self.own._look()

    def _write(self, op: Operation[T]) -> T:
        raise InvalidOperation(
            "a rule only looks at a record. It can read other records, but not change any"
        )

    def _committed(self, view: Snapshot) -> Snapshot:
        return self.own._committed(view)


def _run_in[T](cluster: Cluster, context: Joined | ReadOnly, name: str, work: Callable[[], T]) -> T:
    """``work()``, whose operations go to ``context``."""
    entry = Running(cluster, context, name)
    token = running.set(entry)
    try:
        return work()
    finally:
        entry.context = None
        running.reset(token)


def transact[T](database: Database, name: str, work: Callable[[Joined], T]) -> T:
    """``work`` in the transaction that this thread is in already. An error then
    undoes what ``work`` has written, and nothing else. Without one, ``work``
    gets a transaction, which is committed, and runs again after a conflict.
    ``name`` is that of the function, for messages."""
    cluster = database._cluster
    own = database._own
    context = database._ctx
    if isinstance(context, Joined):
        context.store()
        return _part_of(context.own, lambda: _with_changes(context, work))
    if isinstance(context, ReadOnly):
        raise only_looks()
    if own is not cluster._auto:  # a transaction that somebody began by hand
        by_hand = Joined(own)  # type: ignore[arg-type]
        return _part_of(by_hand.own, lambda: _run_in(cluster, by_hand, name, lambda: work(by_hand)))

    def begin(txn: Transaction) -> T:
        joined = Joined(txn)
        return _run_in(cluster, joined, name, lambda: work(joined))

    return cluster._transact(begin, ATTEMPTS)


def only_looks() -> InvalidOperation:
    return InvalidOperation("a rule only looks at a record, and this function may change some")


def _part_of[T](txn: Transaction, work: Callable[[], T]) -> T:
    """``work()``, all of it or nothing, within a transaction that goes on."""
    saved = txn._save()
    try:
        return work()
    except BaseException:
        txn._undo(saved)
        raise


def _with_changes[T](context: Joined, work: Callable[[Joined], T]) -> T:
    """``work``, called by a function that goes on changing records after it."""
    outer = context.changes
    try:
        return work(context)
    finally:
        context.changes = outer


# --- @db.transaction ----------------------------------------------------------------------


_TRANSACTION = "@db.transaction"


def in_transaction[**P, R](database: Database, function: Callable[P, R]) -> Callable[P, R]:
    check_function(function, _TRANSACTION)
    name = name_of(function)

    @functools.wraps(function)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        return transact(database, name, lambda _: done(function(*args, **kwargs), function))

    return run


def name_of(function: Callable[..., Any]) -> str:
    return getattr(function, "__name__", type(function).__name__)


def check_function(function: object, line: str, *, asynchronous: bool = False) -> None:
    """Whether ``function`` can stand below ``line``. ``asynchronous``: on the
    asyncio side."""
    if not callable(function) or isinstance(function, type):
        block = ". (For a with block, use db.cluster.transaction().)"
        raise ValidationError(
            f"{line} stands in the line above a function, without brackets behind it"
            f"{block if line == _TRANSACTION else ''}"
        )
    if not asynchronous and (
        inspect.iscoroutinefunction(function) or inspect.isasyncgenfunction(function)
    ):
        raise ValidationError(
            f"{shown(name_of(function))} is an async function. For these, begin with: "
            "from senorita.asyncio import db"
        )
    if inspect.isgeneratorfunction(function) or inspect.isasyncgenfunction(function):
        raise ValidationError(
            f"{shown(name_of(function))} is a generator, which goes on after the transaction is "
            "over. Return a list instead"
        )


def done[T](result: T, function: Callable[..., Any]) -> T:
    """``result`` of a function, unless it has yet to do its work."""
    if isinstance(result, CoroutineType):
        result.close()
        raise InvalidOperation(
            f"{shown(name_of(function))} gave back a coroutine, whose work would come after the "
            "transaction. For async functions, begin with: from senorita.asyncio import db"
        )
    return result


# --- @db.<collection>.update --------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Found:
    """The records that a function was called for."""

    selection: Selection | None
    #: The key of the only one, if there is no selection.
    key: Any = None

    @classmethod
    def of(cls, coll: Collection, what: Any, function: Callable[..., Any]) -> Found:
        """``what``: a condition, a selection, a key, or a record that has one."""
        if isinstance(what, (Template, Condition)):
            what = coll.where(what)
        if not isinstance(what, Records):
            return cls(None, what)
        found = what._selected()
        other = found._collection
        if other.database.cluster is not coll.database.cluster or other.full_name != coll.full_name:
            raise ValidationError(
                f"{shown(name_of(function))} changes records of {coll.name}, and got a selection "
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
            key = self.key
            return {"filter": {coll._key: key.get(coll._key) if isinstance(key, Mapping) else key}}
        order = self.selection._order
        sort = None if order is None else {".".join(parts): way for parts, way in order}
        return {"filter": self.selection._spec(), "sort": sort}

    def matches(self, coll: Collection, view: Snapshot, budget: Budget) -> Iterator[Match]:
        """The records, each as a :class:`Draft`."""
        found = self.selection
        if found is not None and found._limit == 0:
            return iter(())
        layout = coll._layout(view)
        if found is not None:
            query = coll._query(found._spec(), found._order, found._limit, found._skip, read_draft)
            return query(view, budget, layout)
        if layout is None:
            return iter(())
        name, key = layout.key, self.key
        if isinstance(key, Mapping):  # a record
            if name not in key:
                raise ValidationError(
                    f"this record has no field {shown(name)}, which is the key of {coll.name}"
                )
            key = key[name]
        return coll._with_key(key, name, read_draft)(view, budget, layout)


def _missing(coll: Collection, key: object) -> NotFound:
    hint = ""
    if isinstance(key, str) and any(sign in key for sign in ("<", ">", "==", " in ")):
        hint = '. (For a condition, put a t before the quotes: t"price < {limit}")'
    return NotFound(f"{coll.name} has no record with this key{hint}")


class Changing[**P, R](Protocol):
    """What ``@db.<collection>.update`` makes of a function. With the key of a record,
    or the record, a call gives back what the function returns; with a condition or
    a selection, the number of records."""

    __name__: str
    __wrapped__: Callable[Concatenate[Any, P], R]

    @overload
    def __call__(
        self, records: Template | Condition | Records, /, *args: P.args, **kwargs: P.kwargs
    ) -> int: ...
    @overload
    def __call__(self, key: Any, /, *args: P.args, **kwargs: P.kwargs) -> R: ...


def changing(collection: Collection, function: Callable[..., Any]) -> Callable[..., Any]:
    check_function(function, f"@db.{collection.name}.update")
    name = name_of(function)
    nothing = object()

    @functools.wraps(function)
    def run(what: Any = nothing, /, *args: Any, **kwargs: Any) -> Any:
        if what is nothing:
            what = first_by_name(function, kwargs)
        found = Found.of(collection, what, function)
        budget = collection._budget(None)
        budget.start()
        error: Exception | None = None
        try:
            return transact(
                collection._db,
                name,
                lambda context: _through(
                    going_through(collection, found, context, budget),
                    budget,
                    lambda draft: done(function(draft, *args, **kwargs), function),
                ),
            )
        except Exception as exc:
            error = exc
            raise
        finally:
            finished(collection, found, budget, name, error)

    return run


def finished(
    coll: Collection, found: Found, budget: Budget, name: str, error: Exception | None
) -> None:
    """Measure a call of a function that changes records."""
    took = int((monotonic() - budget.began) * 1e9)
    if not isinstance(error, SenoritaError):
        error = None  # the function's own
    details = {**found.details(coll), "function": name}
    coll._db.cluster._metrics.finish("update", took, error, coll, budget, details)


def first_by_name(function: Callable[..., Any], values: dict[str, Any]) -> Any:
    """The record of ``sell(product="Desk lamp", pieces=2)``."""
    name = next(iter(inspect.signature(function).parameters), None)
    if name in values:
        return values.pop(name)
    raise ValidationError(
        f"{name_of(function)}() needs a record first: its key, or a condition for several. "
        "What the function itself takes comes after it"
    )


#: What :func:`going_through` gives: a record for the function, or ``None``.
Steps = Generator[Draft | None, Any, Any]


def going_through(coll: Collection, found: Found, context: Joined, budget: Budget) -> Steps:
    """Give every record of ``found`` to the caller, who sends back what the function
    returned for it, and store what the function has changed. Returns what the
    whole call gives back.

    It gives ``None`` before everything that may have to wait for the disk or may
    take long: for ``asyncio``, a thread goes on there."""
    txn = context.own
    one = found.selection is None
    count = 0
    draft: Any
    result: Any = None
    with txn._read() as view:  # later changes are not in it, and nothing is found twice
        layout = coll._layout(view)
        changes = context.changes = Changes(coll, context, layout)
        matches = found.matches(coll, view, budget)
        while batch := _some(matches):
            assert layout is not None
            for pk, raw, draft in batch:
                # As it is by now: the function may have changed it for one before.
                now = txn._newest(layout.tree, pk, raw)
                if now is None:
                    continue
                if now is not raw:
                    raw, draft = now, read_draft(now)
                key = draft[layout.key]
                written = txn._size
                result = yield draft
                if one or changes.slow(raw):
                    yield None
                stored = changes.take(pk, raw, key, draft)
                count += 1
                if changes.full:
                    yield None
                    changes.store()
                if stored is raw and (one or txn._size != written):
                    # The function has only looked at it, and by what it saw it has
                    # written something else. (Of many records, not every one
                    # counts: a pass over all of them would never succeed.)
                    txn._depend_on(layout.tree, pk)
                if one and result is draft:  # a change to it would come too late
                    result = Record(draft.copy()) if stored is None else read_record(stored)
            yield None
        changes.store()
    context.changes = None
    if not one:
        return count
    if not count:
        raise _missing(coll, found.key)
    return result


def _some(matches: Iterator[Match]) -> list[Match]:
    """The next records: a group, or fewer if they are big."""
    group: list[Match] = []
    size = 0
    for match in matches:
        group.append(match)
        size += len(match[1])
        if len(group) == _GROUP or size >= CHUNK_BYTES:
            break
    return group


def advance(steps: Steps, answer: Any = None) -> tuple[Draft | None, Any]:
    """The next record for the function, which returned ``answer`` for the last one.
    Or ``None``, and what the whole call gives back."""
    try:
        draft = steps.send(answer)
        while draft is None:
            draft = next(steps)
    except StopIteration as end:
        return None, end.value
    return draft, None


def _through(steps: Steps, budget: Budget, function: Callable[[Draft], Any]) -> Any:
    """Call ``function`` with every record."""
    try:
        draft, result = advance(steps)
        while draft is not None:
            began = monotonic()
            answer = function(draft)
            budget.pause(monotonic() - began)  # the function's time does not count
            draft, result = advance(steps, answer)
        return result
    finally:
        steps.close()


class Changes:
    """The records of one collection that a function has changed. They are stored
    in groups, which is faster, but before the function's next operation, which
    has to see them."""

    __slots__ = ("_coll", "_context", "_failed", "_key", "_records", "_rules", "_size", "_tree")

    def __init__(self, coll: Collection, context: Joined, layout: Any) -> None:
        self._coll = coll
        self._context = context
        if layout is not None:
            self._tree = layout.tree
            self._key = layout.key
        self._rules = rules_of(coll)
        self._records: list[tuple[bytes, bytes, bytes]] = []
        self._size = 0
        #: Why they could not be stored.
        self._failed: BaseException | None = None

    def slow(self, raw: bytes) -> bool:
        """Whether ``take()`` may take long. (Rules can read other records.)"""
        return bool(self._rules) or len(raw) > _BIG

    @property
    def full(self) -> bool:
        """Whether it is time to store what was taken."""
        return len(self._records) >= _GROUP or self._size >= CHUNK_BYTES

    def take(self, pk: bytes, raw: bytes, value: Any, draft: dict[str, Any]) -> bytes | None:
        """What to store after a call of the function, which got ``draft``, with the
        key ``value``: ``raw`` itself if it changed nothing, and ``None`` if it has
        deleted the record."""
        now = self._context.own._newest(self._tree, pk, raw)
        if now is None:
            return None  # it stays deleted
        coll, key = self._coll, self._key
        if next(iter(draft), None) != key or draft[key] is not value:
            if key not in draft or encode_key(draft[key], coll._naive) != pk:
                raise ValidationError(key_stays(key))
            # The key stays the first field, and as it was: 1.0 is the key 1.
            draft = {key: value, **{name: draft[name] for name in draft if name != key}}
        new_raw = coll._encode(draft)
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
        self._records.append((pk, raw, new_raw))
        self._size += len(new_raw)
        return new_raw

    def store(self) -> None:
        """Store what was taken so far. Once that has failed, it fails each time: the
        function may take the error for one of the operation that it was making, and
        catch it, but its changes must not get lost without a word."""
        if self._failed is not None:
            raise self._failed
        if not self._records:
            return
        records, self._records, self._size = self._records, [], 0
        coll = self._coll

        def op(view: Snapshot, batch: WriteBatch) -> None:
            layout = coll._layout(view)
            assert layout is not None
            writer = coll._index_writer(view, batch, layout)
            for pk, raw, new_raw in records:
                batch.put(layout.tree, pk, new_raw)
                writer.change(pk, raw, new_raw)
            coll._store_specs(batch, layout, writer)

        try:
            self._context.own._write(op)
        except BaseException as error:
            self._failed = error
            raise


# --- @db.<collection>.rule ----------------------------------------------------------------


def with_rule[R: Callable[..., Any]](collection: Collection, function: R) -> R:
    check_function(function, f"@db.{collection.name}.rule")
    name = name_of(function)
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
    codes = [getattr(inspect.unwrap(rule), "__code__", None) for rule in (old, new)]  # type: ignore[arg-type]
    return codes[0] is not codes[1]


def rules_of(coll: Collection) -> Rules | None:
    """The rules for what is stored in ``coll``, if it has any."""
    by_name = coll._db._cluster._rules.get(coll._db._name)
    return None if by_name is None else by_name.get(coll._name)


def obey(coll: Collection, rules: Rules, raws: Iterable[bytes]) -> None:
    """Raise if one of ``rules`` refuses one of these records, which are about to
    be stored."""

    def check() -> None:
        for n, raw in enumerate(raws):
            record = read_record(raw)
            try:
                for rule in tuple(rules):
                    _ask(rule, record, coll)
            except ValidationError as error:
                error._at = (n,)
                raise

    _run_in(coll._db._cluster, ReadOnly(coll._ctx), "a rule", check)


def _ask(rule: Callable[[Record], Any], record: Record, coll: Collection) -> None:
    refused = f"{coll.name}: {name_of(rule).replace('_', ' ').strip()}"
    try:
        answer = done(rule(record), rule)
        if answer is None or answer:
            return
    except AttributeError as error:
        if isinstance(error.obj, Record):  # the record lacks what the rule is about
            raise ValidationError(f"{refused} ({error})") from error
        raise
    raise ValidationError(refused)
