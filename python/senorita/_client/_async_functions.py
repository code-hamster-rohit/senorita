"""``@db.transaction`` and its relatives for ``asyncio`` (M7 design, step 7b)::

    from senorita.asyncio import db


    @db.products.update
    async def sell(product, pieces):
        product.stock -= pieces
        await db.orders.add(product=product.name, pieces=pieces)


    await sell("Desk lamp", 2)

The function runs on the event loop. What may have to wait for the disk is done by a
thread of the cluster, which then works for the function's task: ``on_behalf()``.
"""

from __future__ import annotations

import asyncio
import dis
import functools
import inspect
from collections.abc import Awaitable, Callable, Coroutine
from time import monotonic
from types import CodeType
from typing import TYPE_CHECKING, Any

from ..errors import InvalidOperation, ValidationError, WriteConflict, shown
from . import _functions
from ._functions import (
    ATTEMPTS,
    Changes,
    Found,
    Joined,
    ReadOnly,
    Running,
    Steps,
    advance,
    check_function,
    finished,
    first_by_name,
    going_through,
    identity,
    name_of,
    on_behalf,
    only_looks,
    running,
)
from ._runner import AT_ONCE, Lane, Runner, route
from .records import Draft, Record
from .transaction import FUNCTION_ALONE, OPTIMISTIC_ATTEMPTS, _Alone, _backoff_delay

if TYPE_CHECKING:
    from contextvars import Token

    from .aio import AsyncCollection, AsyncDatabase
    from .cluster import Cluster

__all__ = ["again", "changing", "in_transaction", "with_rule"]


# --- a transaction, or a part of one --------------------------------------------------------


class _Part:
    """What one call of a function does: a transaction of its own, or a part of the
    one that its task is in already. An error undoes it, and nothing else."""

    def __init__(self, database: AsyncDatabase, name: str) -> None:
        sync = database._sync
        self._cluster = sync._cluster
        self._runner = database._runner
        self._name = name
        self._owner = identity()
        context = sync._ctx
        if isinstance(context, ReadOnly):
            raise only_looks()
        own = sync._own
        self._context: Joined | None = None
        self._nested = isinstance(context, Joined)
        if isinstance(context, Joined):
            self._context = context
        elif own is not self._cluster._auto:  # a transaction that somebody began by hand
            self._context = Joined(own)  # type: ignore[arg-type]
        #: It has a transaction of its own.
        self.whole = self._context is None
        self._entry: Running | None = None
        self._token: Token[Running | None] | None = None
        self._saved: Any = None
        self._outer: Changes | None = None
        self.steps: Steps | None = None

    async def run[T](self, fn: Callable[..., T], /, *args: Any) -> T:
        """``fn()`` in a thread of the cluster."""
        return await self._runner.run(on_behalf, self._owner, fn, *args)

    async def do[T](self, work: Callable[[_Part], Awaitable[T]]) -> T:
        """All that ``work`` does, or nothing. It calls ``begin()`` and ``finish()``
        in a thread, and ``enter()`` between them."""
        try:
            return await work(self)
        except BaseException:
            self._undo()
            raise
        finally:
            self._leave()

    def begin(self) -> Joined:
        context = self._context
        if context is None:
            context = self._context = Joined(self._cluster.transaction())
        else:
            context.store()
            self._outer = context.changes
            self._saved = context.own._save()
        if not self._nested:
            self._entry = Running(self._cluster, context, self._name, self._owner)
            running.set(self._entry)  # for the rest of this call: it has a copy of its own
        return context

    def enter(self) -> None:
        """From here on, what the task does belongs to it."""
        if self._entry is not None:
            self._token = running.set(self._entry)

    def finish(self) -> None:
        if self.whole:
            assert self._context is not None
            self._context.own.commit()

    def _undo(self) -> None:
        if self._context is None:
            return  # it did not begin
        if self.whole:
            self._context.own.rollback()
        elif self._saved is not None:
            self._context.own._undo(self._saved)

    def _leave(self) -> None:
        if self.steps is not None:
            self.steps.close()
        if self._entry is not None:
            self._entry.context = None
            if self._token is not None:
                running.reset(self._token)
        elif self._saved is not None:
            assert self._context is not None
            self._context.changes = self._outer


async def _transact[T](
    database: AsyncDatabase, name: str, work: Callable[[_Part], Awaitable[T]]
) -> T:
    """``work`` as a part of the transaction that this task is in, or in one of its
    own, again and again if there are conflicts. ``name`` is that of the function."""
    part = _Part(database, name)
    if not part.whole:
        return await part.do(work)
    return await again(
        database._runner,
        database._sync._cluster,
        lambda: _Part(database, name).do(work),
        ATTEMPTS,
    )


async def again[T](
    runner: Runner, cluster: Cluster, once: Callable[[], Awaitable[T]], attempts: int
) -> T:
    """``once()``, which is a transaction. After a conflict it is done again,
    ``attempts`` times in all, the last ones alone (see ``Cluster._transact``)."""
    attempt = 1
    while True:
        try:
            if attempt > 1 and (attempt > OPTIMISTIC_ATTEMPTS or attempt == attempts):
                return await _alone(runner, cluster, once)
            return await once()
        except WriteConflict:
            if attempt == attempts:
                raise
        await asyncio.sleep(_backoff_delay(attempt))
        attempt += 1


async def _alone[T](runner: Runner, cluster: Cluster, once: Callable[[], Awaitable[T]]) -> T:
    """``once()`` while nobody else can commit (see ``_Gate``).

    All threads of the cluster may be waiting for that to end. So this task gets a
    thread for itself, which also is the one that holds the gate."""
    other = route.get()
    if isinstance(other, Lane) and other.for_calls_of(runner):
        return await once()  # it is alone already
    own: Runner | None = None
    held: _Alone | None = None

    def start() -> None:  # not on the event loop, where it can take long
        nonlocal own
        own = Runner()

    def enter() -> None:
        nonlocal held
        held = cluster._gate.enter_exclusive(FUNCTION_ALONE)

    def leave() -> None:
        if held is not None:
            cluster._gate.exit_exclusive(held)

    async with runner.inbox(asyncio.get_running_loop()).alone:
        lane: Lane | None = None
        token = None
        try:
            await runner.run(start)
            assert own is not None
            await own.run(enter)
            lane = Lane(own, runner)
            token = route.set(lane)
            return await once()
        finally:
            if token is not None:
                route.reset(token)
            if lane is not None:
                lane.runner = None
            if own is not None:
                try:
                    await own.run(leave)
                finally:
                    own.shutdown()


# --- the three lines ------------------------------------------------------------------------


def _is_async(function: Callable[..., Any]) -> bool:
    """Whether it has to be awaited, also below other decorators."""
    return inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        inspect.unwrap(function)
    )


def in_transaction[**P, R](
    database: AsyncDatabase, function: Callable[P, Coroutine[Any, Any, R]]
) -> Callable[P, Coroutine[Any, Any, R]]:
    check_function(function, "@db.transaction", asynchronous=True)
    name = name_of(function)
    if not _is_async(function):
        raise ValidationError(
            f"{shown(name)} has to be an async def, and to await what it does with the database"
        )

    @functools.wraps(function)
    async def run(*args: P.args, **kwargs: P.kwargs) -> R:
        async def work(part: _Part) -> R:
            await part.run(part.begin)
            part.enter()
            result = await function(*args, **kwargs)
            await part.run(part.finish)
            return result

        await database._ready()
        return await _transact(database, name, work)

    return run


def changing(
    collection: AsyncCollection, function: Callable[..., Any]
) -> Callable[..., Coroutine[Any, Any, Any]]:
    check_function(function, f"@db.{collection.name}.update", asynchronous=True)
    if not _is_async(function):
        return _changing_in_a_thread(collection, function)
    name = name_of(function)

    @functools.wraps(function)
    async def run(*args: Any, **kwargs: Any) -> Any:
        what, args = _first(function, args, kwargs)
        await collection.database._ready()
        sync = collection._sync
        found = Found.of(sync, what, function)
        budget = sync._budget(None)
        budget.start()

        async def work(part: _Part) -> Any:
            def begin() -> tuple[Steps, Draft | None, Any]:
                steps = part.steps = going_through(sync, found, part.begin(), budget)
                return steps, *go_on(steps)

            def go_on(steps: Steps) -> tuple[Draft | None, Any]:
                draft, result = advance(steps)
                if draft is None:
                    part.finish()  # with the last changes, in one go
                return draft, result

            steps, draft, result = await part.run(begin)
            part.enter()
            while draft is not None:
                began = monotonic()
                answer = await function(draft, *args, **kwargs)
                budget.pause(monotonic() - began)
                draft = steps.send(answer)
                if draft is None:  # what comes next may have to wait for the disk
                    draft, result = await part.run(go_on, steps)
            return result

        error: Exception | None = None
        try:
            return await _transact(collection.database, name, work)
        except Exception as exc:
            error = exc
            raise
        finally:
            finished(sync, found, budget, name, error)

    return run


def _changing_in_a_thread(
    collection: AsyncCollection, function: Callable[..., Any]
) -> Callable[..., Coroutine[Any, Any, Any]]:
    """For a plain function: all of it is one call of a thread, which is faster."""
    _uses_nothing_to_await(function)
    call = _functions.changing(collection._sync, function)

    @functools.wraps(function)
    async def run(*args: Any, **kwargs: Any) -> Any:
        what, args = _first(function, args, kwargs)
        return await collection._run(call, what, *args, **kwargs)

    return run


def _first(
    function: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
) -> tuple[Any, tuple[Any, ...]]:
    """The records that ``function`` is called for, and its other arguments."""
    what = args[0] if args else first_by_name(function, kwargs)
    if hasattr(type(what), "_selected"):  # a selection of the asyncio side
        what = what._selected()
    return what, args[1:]


def with_rule[R: Callable[..., Any]](collection: AsyncCollection, function: R) -> R:
    check_function(function, f"@db.{collection.name}.rule", asynchronous=True)
    if _is_async(function):
        _functions.with_rule(collection._sync, _at_once(function))
    else:
        _uses_nothing_to_await(function)
        _functions.with_rule(collection._sync, function)
    return function


def _at_once(function: Callable[..., Coroutine[Any, Any, Any]]) -> Callable[[Record], Any]:
    """An async rule as a plain function. It is asked in the middle of an operation, in
    a thread. What it awaits of the database is done there, so it never has to wait."""

    @functools.wraps(function)
    def rule(record: Record) -> Any:
        coroutine = function(record)
        token = route.set(AT_ONCE)
        try:
            coroutine.send(None)
        except StopIteration as end:
            return end.value
        except RuntimeError as error:
            if str(error) != "no running event loop":
                raise
            raise _only_the_database() from error
        finally:
            route.reset(token)
            coroutine.close()
        raise _only_the_database()

    return rule


def _only_the_database() -> InvalidOperation:
    return InvalidOperation(
        "a rule is asked in the middle of an operation. It can await the database, but nothing else"
    )


def _uses_nothing_to_await(function: Callable[..., Any]) -> None:
    """A plain function cannot await, so whatever it asked of the database would not
    happen. In a rule, the coroutine would even count as a yes."""
    name = _awaited_name(function)
    if name is not None:
        raise ValidationError(
            f"{shown(name_of(function))} uses {name}, so it has to be an async def, and to await "
            f"what it does with {name}"
        )


def _awaited_name(function: Callable[..., Any]) -> str | None:
    """The name by which ``function`` uses something of the asyncio side."""
    from .aio import AsyncCluster, AsyncDatabase, AsyncRecords, AsyncTransaction

    function = inspect.unwrap(function)
    code = getattr(function, "__code__", None)
    if code is None:
        return None
    outside = getattr(function, "__globals__", {})
    cells = dict(zip(code.co_freevars, getattr(function, "__closure__", None) or (), strict=False))
    codes: list[CodeType] = [code]
    while codes:
        code = codes.pop()
        codes += [value for value in code.co_consts if isinstance(value, CodeType)]
        for step in dis.get_instructions(code):
            name = step.argval
            if step.opname.startswith("LOAD_GLOBAL"):
                value = outside.get(name)
            elif step.opname.startswith("LOAD_DEREF") and name in cells:
                try:
                    value = cells[name].cell_contents
                except ValueError:  # it has no value yet
                    continue
            else:
                continue
            if isinstance(value, (AsyncDatabase, AsyncRecords, AsyncCluster, AsyncTransaction)):
                return str(name)
    return None
