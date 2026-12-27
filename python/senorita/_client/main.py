"""The database of a program: ``senorita.open("data")``, and ``senorita.db``, which
opens itself as the setup file says (M7 design, step 7b). Both are there for
``asyncio``, too: ``senorita.asyncio.open()`` and ``senorita.asyncio.db``."""

from __future__ import annotations

import atexit
import functools
import logging
import os
import threading
import warnings
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from .. import _logs as logs
from .._config import PACKAGE, Config
from ..errors import ConfigurationError
from . import _setup
from ._functions import Rules
from ._runner import Runner
from ._setup import CONFIG_FILE, MEMORY_PATH, Setup
from .aio import AsyncCluster, AsyncDatabase, Later, _Opening
from .cluster import DATA_FILE, Cluster, check_not_half_gone, open_cluster
from .database import Database
from .encryption import Encryption

__all__ = [
    "AsyncMainDatabase",
    "MainDatabase",
    "async_db",
    "db",
    "open_async_database",
    "open_database",
]


def open_database(
    folder: str | os.PathLike[str],
    *,
    create: bool = True,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **settings: Any,
) -> Database:
    """Open the database in ``folder``: ``db = senorita.open("data")``. If the folder
    is not there, it is created, or with ``create=False``, that is an error. The
    folder ``":memory:"`` is none: the database is in memory, and nothing is saved.

    A program needs one database, as a rule. Then ``from senorita import db`` is
    simpler: it opens itself, and all modules of the program can share it.

    Close it at the end, or use it in a ``with`` block. If it is left open, it is
    closed when the program ends. One process at a time can have a folder open. If
    another one has it, this waits a second, because that one may be ending just now.

    The settings come from ``settings``, such as ``cache_size="1GiB"``, from
    environment variables and from a ``senorita.toml`` in the folder, which can also
    say what the collections need. ``config`` takes the place of the last two.
    ``encryption`` is an :class:`Encryption`, or ``"none"`` if a new database need
    not be encrypted.
    """
    if config is not None:
        setup = Setup()
    else:
        file = None if os.fspath(folder) == MEMORY_PATH else Path(folder) / CONFIG_FILE
        setup, config = _setup.read(file if file and file.is_file() else None, main=False)
        if setup.folder is not None and Path(setup.folder).resolve() != Path(folder).resolve():
            raise ConfigurationError(f"{setup.file} is for another folder: {setup.folder}")
    return _open(folder, create and setup.create, setup, config, encryption, settings)


def open_async_database(
    folder: str | os.PathLike[str],
    *,
    create: bool = True,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **settings: Any,
) -> _Opening[AsyncDatabase]:
    """Open the database in ``folder`` for ``asyncio``. The arguments are those of
    :func:`senorita.open`.

    Use it in an ``async with`` block, which closes the database at its end, or
    await it::

        async with senorita.asyncio.open("data") as db:
            await db.products.add(name="Desk lamp", price=35)

    A program needs one database, as a rule. Then ``from senorita.asyncio import db``
    is simpler.
    """
    opener = functools.partial(
        open_database, folder, create=create, config=config, encryption=encryption, **settings
    )
    return _Opening(opener, _for_asyncio)


def _for_asyncio(database: Database, runner: Runner) -> AsyncDatabase:
    return AsyncDatabase(AsyncCluster(database.cluster, runner), database)


def _open(
    folder: str | os.PathLike[str],
    create: bool,
    setup: Setup,
    config: Config,
    encryption: Encryption | str | None,
    settings: dict[str, Any],
) -> Database:
    if not create and os.fspath(folder) != MEMORY_PATH and not Path(folder, DATA_FILE).exists():
        check_not_half_gone(Path(folder).absolute())
        raise ConfigurationError(
            f"there is no database in {Path(folder).absolute()}, and create = false says not to "
            "make one"
        )
    cluster = open_cluster(folder, create=create, config=config, encryption=encryption, **settings)
    try:
        _setup.apply(setup, cluster)
    except BaseException:
        cluster.close()
        raise
    cluster._setup = setup
    with _lock:
        _to_close.add(cluster)
    return cluster[setup.name]


_lock = threading.Lock()
#: What ``open_database`` opened, to be closed when the program ends.
_to_close: weakref.WeakSet[Cluster] = weakref.WeakSet()


@atexit.register
def _close_all() -> None:
    with _lock:
        clusters = list(_to_close)
    for cluster in clusters:
        try:
            cluster.close()
        except Exception as error:
            logs.log(
                logging.ERROR,
                "close",
                f"the database could not be closed at the end of the program: {error}",
                exc_info=error,
            )


#: What a database has that is open.
_OPENED = ("_name", "_own", "_cluster")


class MainDatabase(Database):
    """``senorita.db``: the database that the setup file describes. It opens at its
    first use, and is closed when the program ends."""

    def __init__(self) -> None:
        # What the others get when they are made (``_cluster``, ``_name`` and
        # ``_own``) is missing until it opens: ``__getattr__`` sees to that.
        self._opening = threading.RLock()
        self._named: str | None = None
        # They are the program's, and stay when it closes and opens again.
        self._rules: dict[str, Rules] = {}

    @property
    def _is_open(self) -> bool:
        return "_cluster" in self.__dict__

    def _all_rules(self) -> dict[str, Rules]:
        return self._rules

    def __getattr__(self, name: str) -> Any:
        if name not in _OPENED:
            return super().__getattr__(name)
        with self._opening:
            if name not in self.__dict__:  # another thread may have opened it meanwhile
                self._open()
            return self.__dict__[name]

    def _open(self) -> None:
        file = _setup.find()
        setup, config = _setup.read(file, main=True)
        folder = setup.folder or str(
            (_setup.program_folder() if file is None else file.parent) / "data"
        )
        if folder != MEMORY_PATH:
            inside = Path(folder) / CONFIG_FILE
            if inside.is_file() and (file is None or not inside.samefile(file)):
                if file is None:
                    setup, config = _setup.read(inside, main=True)
                else:
                    warnings.warn(
                        f"there are two setup files. {file} is used, and {inside} is not",
                        skip_file_prefixes=PACKAGE,
                    )
        if self._named not in (None, setup.name):
            # Collections that the program holds on to know the old name.
            raise ConfigurationError(
                "the name of the database cannot change while the program runs"
            )
        opened = _open(folder, setup.create, setup, config, None, {})
        self._named = setup.name
        opened._cluster._rules[setup.name] = self._rules
        self.__dict__.update({name: getattr(opened, name) for name in _OPENED})

    def close(self) -> None:
        """Close the database. The next use opens it again, as the setup file is
        then. (So each test can have its own: set the environment variable
        ``SENORITA_DATABASE__FOLDER`` to ``:memory:``, and close it at the end.)"""
        with self._opening:
            cluster = self.__dict__.get("_cluster")
            if cluster is None:
                return
            for name in _OPENED:
                del self.__dict__[name]
            cluster.close()

    def __dir__(self) -> list[str]:
        if self._is_open:
            return super().__dir__()
        return list(object.__dir__(self))  # not worth opening it

    # There is one of it, also for copy and pickle, and to ask for its name would open it.
    def __reduce__(self) -> str:
        return "db"

    def __eq__(self, other: object) -> bool:
        return self is other

    def __hash__(self) -> int:
        return object.__hash__(self)

    def __repr__(self) -> str:
        if self._is_open:
            return super().__repr__()
        return "<Database of the setup file, not open yet>"


class AsyncMainDatabase(AsyncDatabase):
    """``senorita.asyncio.db``: the same database as ``senorita.db``, for ``asyncio``.
    A thread opens it at its first use, so the event loop goes on meanwhile. (Only
    ``db.cluster`` and ``db.name`` cannot wait for that. If one of them comes
    first, it opens the database at once.)"""

    _sync: MainDatabase

    def __init__(self, database: MainDatabase) -> None:
        self._sync = database
        self._threads: Runner | None = None
        self._facade: AsyncCluster | None = None
        self._making = threading.Lock()

    @property
    def _runner(self) -> Runner:
        runner = self._threads
        if runner is None:
            with self._making:  # there may be an event loop in another thread
                runner = self._threads
                if runner is None:
                    runner = self._threads = Runner(start_all=True)
        if not runner.limited and self._sync._is_open:
            runner.limit(self._sync._cluster.config.max_concurrent_ops)
        return runner

    async def _ready(self) -> None:
        if not self._sync._is_open:
            await self._runner.run(getattr, self._sync, "_cluster")

    def _cursor[C](self, make: Callable[[], C]) -> C:
        return make() if self._sync._is_open else cast("C", Later(make))

    @property
    def cluster(self) -> AsyncCluster:
        """The cluster that it belongs to."""
        cluster = self._sync.cluster
        facade = self._facade
        if facade is None or facade.sync is not cluster:
            facade = self._facade = AsyncCluster(cluster, self._runner)
        return facade

    async def close(self) -> None:
        """Close the database. The next use opens it again, as the setup file is
        then."""
        runner, self._threads, self._facade = self._runner, None, None
        try:
            await runner.run(self._sync.close)
        finally:
            runner.shutdown()

    def __reduce__(self) -> str:
        return "async_db"


_main = MainDatabase()
#: The database that the program's setup file, ``senorita.toml``, describes.
#: Without a file, it is in the folder ``data`` next to the program. It opens at
#: its first use, and is closed when the program ends.
db: Database = _main
#: The same for ``asyncio``: ``from senorita.asyncio import db``.
async_db: AsyncDatabase = AsyncMainDatabase(_main)
