"""The threads behind the asyncio side: they make the blocking calls of one cluster
(M6 design, step 6)."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import contextvars
import functools
import os
import queue
import threading
import weakref
from collections.abc import Callable
from contextvars import ContextVar
from time import perf_counter
from typing import Any, TypeVar

from .._core import NotAtOnce
from ..errors import InvalidOperation
from ._functions import Owner, identity, on_behalf, running

__all__ = ["AT_ONCE", "Lane", "Runner", "route", "settle"]

T = TypeVar("T")

#: How long reads may keep the thread of an event loop in each turn of the loop, in
#: seconds. The tasks that read share it.
_TURN = 0.0005


def _threads() -> int:
    """Threads per cluster: the standard library's default for a thread pool."""
    return min(32, (os.cpu_count() or 1) + 4)


async def settle[R](future: asyncio.Future[R]) -> R:
    """The result of work running elsewhere: a thread, or a task.

    If the caller is cancelled meanwhile, the work cannot be stopped midway,
    so wait until it has finished and only then let the cancellation through.
    When ``CancelledError`` reaches the caller, nothing still runs on its
    behalf: a commit has happened or failed, a cursor is not mid-fetch.
    """
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            with contextlib.suppress(BaseException):  # cancelled again, or the work failed
                await asyncio.shield(future)
        if not future.cancelled():
            future.exception()  # retrieved, so asyncio does not warn about it
        raise


class Lane:
    """A thread for the calls of one task, while its function runs alone (see
    ``_Gate``): the other threads may all be waiting for it to end."""

    __slots__ = ("_instead_of", "_owner", "runner")

    def __init__(self, runner: Runner, instead_of: Runner) -> None:
        self.runner = runner
        self._instead_of = instead_of
        self._owner: Owner = identity()

    def for_calls_of(self, runner: Runner) -> bool:
        """Whether it is there for a call that this task makes of ``runner``. (Tasks
        that it starts have it, too, and may still have it when it is over.)"""
        return self._instead_of is runner and self._owner == identity()


class _AtOnce:
    """There is no event loop: a call is made here and now."""


AT_ONCE = _AtOnce()
#: How the calls of a task are made, if not by the threads of the cluster.
route: ContextVar[Lane | _AtOnce | None] = ContextVar("senorita_route", default=None)


class _Call:
    """One call that a runner's thread makes for an event loop."""

    __slots__ = ("after", "error", "finished", "fn", "future", "inbox", "result")

    def __init__(self, fn: Callable[[], Any], inbox: _Inbox) -> None:
        self.fn: Callable[[], Any] | None = fn
        self.inbox = inbox
        self.future: asyncio.Future[Any] = inbox.loop.create_future()
        self.result: Any = None
        self.error: BaseException | None = None
        #: Set on the loop once the thread is done with the call.
        self.finished = False
        #: Waits for that, after the caller was cancelled.
        self.after: asyncio.Future[None] | None = None


class _Inbox:
    """The calls finished for one event loop. The loop takes all of them
    each time it is woken, so under load many calls share one wakeup."""

    __slots__ = (
        "alone",
        "busy",
        "calls",
        "lock",
        "loop",
        "reader",
        "readers",
        "share",
        "slots",
        "woken",
    )

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.lock = threading.Lock()
        self.calls: list[_Call] = []
        self.woken = False  # the loop was asked to take the calls
        #: One for each operation that may run or wait for a thread at once.
        self.slots: asyncio.Semaphore | None = None
        #: For functions that run alone: one after another.
        self.alone = asyncio.Lock()
        #: For the reads on its thread (``Runner.at_once``): the task that read last in
        #: this turn of the loop, for how long, how many have, and how long each may.
        self.reader: asyncio.Task[Any] | None = None
        self.busy = 0.0
        self.readers = 0
        self.share = _TURN

    def turn(self) -> None:
        """A new turn of the loop: every task may read again."""
        self.share = _TURN / self.readers
        self.reader, self.readers = None, 0

    def put(self, call: _Call) -> None:
        """From a runner's thread: hand over a finished call."""
        with self.lock:
            self.calls.append(call)
            if self.woken:
                return
            self.woken = True
        with contextlib.suppress(RuntimeError):  # the loop is closed: nobody waits
            self.loop.call_soon_threadsafe(self.take)

    def take(self) -> None:
        """On the loop: give the finished calls their outcome."""
        with self.lock:
            calls, self.calls = self.calls, []
            self.woken = False
        for call in calls:
            call.finished = True
            future = call.future
            if not future.done():
                error = call.error
                if error is None:
                    future.set_result(call.result)
                elif isinstance(error, StopIteration):  # a future refuses it
                    # As Python does for generators (PEP 479). Not its repr:
                    # that would show the value it carries.
                    wrapped = RuntimeError("the call raised StopIteration")
                    wrapped.__cause__ = error
                    future.set_exception(wrapped)
                else:
                    future.set_exception(error)
            if call.after is not None and not call.after.done():
                call.after.set_result(None)


#: Runners whose threads may still run, for the end of the interpreter.
_RUNNERS: weakref.WeakSet[Runner] = weakref.WeakSet()


@atexit.register
def _stop_runners() -> None:
    """At exit, let every runner finish the calls it was given, as a
    ``ThreadPoolExecutor`` would: its threads are daemons, so nothing else
    waits for them."""
    for runner in list(_RUNNERS):
        runner.shutdown()
        runner.join()


class Runner:
    """Runs one cluster's blocking calls off the event loop.

    Its threads take calls from a queue and hand each result straight to the
    event loop's future: no ``concurrent.futures`` future, no chain of
    callbacks, no ``asyncio.shield``. A call costs two thread wakeups at
    most, and the results of calls that finish together share one. Several event
    loops can use it, in one thread after another or in several.
    """

    def __init__(self, *, start_all: bool = False) -> None:
        """One thread starts. With ``start_all``, it starts the others at once (see
        ``start_threads()``)."""
        self._size = _threads()
        self._work: queue.SimpleQueue[_Call | None] = queue.SimpleQueue()
        self._threads: list[threading.Thread] = []
        self._inboxes: dict[asyncio.AbstractEventLoop, _Inbox] = {}
        self._ops: int | None = None
        #: Held while a call is given to the threads: without them, it would wait for ever.
        self._giving = threading.Lock()
        self._closed = False
        self._start_thread(start_all)
        _RUNNERS.add(self)

    @property
    def limited(self) -> bool:
        """Whether ``limit()`` was called."""
        return self._ops is not None

    def limit(self, ops: int) -> None:
        """At most ``ops`` operations run or wait for a thread at once, for each
        event loop."""
        self._ops = ops

    def _start_thread(self, start_all: bool = False) -> None:
        name = f"senorita_{len(self._threads)}"
        thread = threading.Thread(target=self._serve, args=(start_all,), name=name, daemon=True)
        self._threads.append(thread)
        try:
            thread.start()
        except BaseException:
            self._threads.remove(thread)
            raise

    def start_threads(self) -> None:
        """Start the rest of the threads. Call it once, from the first
        thread, while it is the only one.

        The caller of ``Thread.start()`` waits until the new thread runs.
        From the event loop, on a busy machine, that wait has taken over
        100 ms (a scheduler time slice), so every thread but the first
        starts here, off the loop, at open.
        """
        while len(self._threads) < self._size:
            self._start_thread()

    def _serve(self, start_all: bool) -> None:
        """A thread: make calls until the runner shuts down."""
        if start_all:
            with contextlib.suppress(RuntimeError):  # no more threads: these have to do
                self.start_threads()
        while (call := self._work.get()) is not None:
            fn, call.fn = call.fn, None
            assert fn is not None
            try:
                call.result = fn()
            except BaseException as exc:
                call.error = exc
            del fn
            call.inbox.put(call)
        self._work.put(None)  # for the next thread

    def inbox(self, loop: asyncio.AbstractEventLoop) -> _Inbox:
        """What there is for each event loop."""
        inbox = self._inboxes.get(loop)
        if inbox is None:
            for old in list(self._inboxes):
                if old.is_closed():
                    self._inboxes.pop(old, None)
            inbox = self._inboxes[loop] = _Inbox(loop)
        if inbox.slots is None and self._ops is not None:
            inbox.slots = asyncio.Semaphore(self._ops)
        return inbox

    async def at_once(self, read: Callable[..., T], /, *args: Any) -> T:
        """``read()`` here, on the thread of the event loop, because to have another
        thread do it takes ten times as long as most reads. It has to raise
        ``NotAtOnce`` if it is not one of these (``transaction.AtOnce``)."""
        if running.get() is not None:
            raise NotAtOnce  # it is for the thread of a function, or of a rule
        loop = asyncio.get_running_loop()
        inbox, task = self.inbox(loop), asyncio.current_task()
        if inbox.reader is task and inbox.busy > inbox.share:
            await asyncio.sleep(0)  # it reads and reads, and never waits for anything
        if inbox.reader is not task:
            if inbox.reader is None:
                loop.call_soon(inbox.turn)
            inbox.reader, inbox.busy = task, 0.0
            inbox.readers += 1
            inbox.share = min(inbox.share, _TURN / inbox.readers)
        began = perf_counter()
        try:
            return read(*args)
        finally:
            inbox.busy += perf_counter() - began

    async def run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        runner = self
        other = route.get()
        if other is not None:
            if isinstance(other, _AtOnce):
                return fn(*args, **kwargs)
            if other.for_calls_of(self):
                runner = other.runner
        inbox = runner.inbox(asyncio.get_running_loop())
        # With the caller's context variables, such as senorita.request_id.
        context = contextvars.copy_context()
        if running.get() is None:
            work = functools.partial(context.run, fn, *args, **kwargs)
        else:  # a function runs, and this may belong to its transaction
            work = functools.partial(context.run, on_behalf, identity(), fn, *args, **kwargs)
        call = _Call(work, inbox)
        if inbox.slots is None:  # while the cluster opens
            return await runner._make(call)  # type: ignore[no-any-return]
        async with inbox.slots:
            return await runner._make(call)  # type: ignore[no-any-return]

    async def _make(self, call: _Call) -> Any:
        """Have a thread make ``call``, and wait for it.

        If the caller is cancelled meanwhile, the call cannot be stopped
        midway, so wait until its thread is done with it and only then let
        the cancellation through. When ``CancelledError`` reaches the caller,
        nothing still runs on its behalf: a commit has happened or failed, a
        cursor is not mid-fetch.
        """
        with self._giving:
            if self._closed:  # while the caller waited for a slot, or just now
                raise InvalidOperation("cluster is closed")
            self._work.put(call)
        try:
            return await call.future
        except asyncio.CancelledError:
            while not call.finished:
                call.after = call.inbox.loop.create_future()
                with contextlib.suppress(asyncio.CancelledError):  # cancelled again
                    await call.after
            raise

    def shutdown(self) -> None:
        """Take no more calls. Those given already are made first."""
        with self._giving:
            if not self._closed:
                self._closed = True
                self._work.put(None)

    def join(self) -> None:
        """Wait until the threads have made every call given (after ``shutdown``)."""
        current = threading.current_thread()
        for thread in list(self._threads):
            if thread is not current:
                thread.join()
