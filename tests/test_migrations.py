"""Migrations (M5 design, section 10)."""

from __future__ import annotations

import datetime as dt
import logging
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import InvalidOperation, Migration, ValidationError, WriteConflict

from ._clusters import create


def add_user(db: Any) -> None:
    db["users"].insert_one({"name": "x"})


def index(db: Any) -> None:
    db["users"].create_index("email")


FIRST = Migration(1, "a user", add_user, transaction=True)
SECOND = Migration(2, "an index", index)


def test_each_runs_once_in_order(cluster: senorita.Cluster, caplog: Any) -> None:
    caplog.set_level(logging.INFO, logger="senorita")
    db = cluster["shop"]
    assert db.migrate([]) == db.migrations() == []
    done = db.migrate([SECOND, FIRST])
    assert [(m.version, m.name) for m in done] == [(1, "a user"), (2, "an index")]
    assert "applied migration 1 ('a user') to shop" in caplog.text
    assert db.migrate([FIRST, SECOND]) == []
    applied = db.migrations()
    assert [(m.version, m.name) for m in applied] == [(1, "a user"), (2, "an index")]
    assert dt.timedelta(0) <= dt.datetime.now(dt.UTC) - applied[0].applied < dt.timedelta(minutes=5)
    assert db["users"].count() == 1 and len(db["users"].list_indexes()) == 2
    third = Migration(10, "another user", add_user)
    assert [m.version for m in db.migrate([FIRST, SECOND, third])] == [10]
    # Every database has its own.
    assert cluster["other"].migrations() == []
    assert len(cluster["other"].migrate([FIRST])) == 1


def test_they_follow_their_database(cluster: senorita.Cluster) -> None:
    cluster["shop"].migrate([FIRST])
    renamed = cluster["shop"].rename("store")
    assert [m.version for m in renamed.migrations()] == [1]
    assert cluster["shop"].migrations() == []
    assert renamed.migrate([FIRST]) == []
    renamed.drop()
    assert cluster["store"].migrations() == []
    assert len(cluster["store"].migrate([FIRST])) == 1


def test_a_list_that_does_not_fit_the_data(cluster: senorita.Cluster) -> None:
    db = cluster["shop"]
    db.migrate([FIRST, Migration(5, "five", add_user)])
    for wrong, message in [
        ([FIRST], "5 .*was applied to 'shop' on .* is not in the list"),
        ([FIRST, Migration(5, "other", add_user)], "is called 'other' there"),
        ([FIRST, SECOND, Migration(5, "five", add_user)], "2 is new, but 5 was already applied"),
    ]:
        with pytest.raises(InvalidOperation, match=message):
            db.migrate(wrong)
    with pytest.raises(ValidationError, match="the same version"):
        db.migrate([FIRST, Migration(1, "again", add_user)])
    with pytest.raises(ValidationError, match="a list of Migration"):
        db.migrate([(1, "x", add_user)])  # type: ignore[list-item]
    with (
        cluster.transaction() as txn,
        pytest.raises(InvalidOperation, match="inside a transaction"),
    ):
        txn["shop"].migrate([FIRST])
    assert db["users"].count() == 2


def test_migrations_that_make_no_sense() -> None:
    wrong: list[tuple[Any, Any, Any]] = [
        (0, "x", print),
        (True, "x", print),
        ("1", "x", print),
        (1, "", print),
        (1, "x" * 201, print),
        (1, 5, print),
        (1, "x", "print"),
    ]
    for version, name, up in wrong:
        with pytest.raises(ValidationError):
            Migration(version, name, up)


def test_one_that_fails(cluster: senorita.Cluster) -> None:
    db = cluster["shop"]
    broken = True

    def up(db: Any) -> None:
        db["users"].insert_one({"_id": 1})
        if broken:
            raise RuntimeError("halfway")

    # With a transaction, nothing of it is left. Without one, what it did is.
    for transaction, left in [(True, 0), (False, 1)]:
        broken = True
        steps = [
            Migration(1, "first", index),
            Migration(2, "second", up, transaction=transaction),
            Migration(3, "third", add_user),
        ]
        with pytest.raises(RuntimeError, match="halfway"):
            db.migrate(steps)
        assert [m.version for m in db.migrations()] == [1]
        assert db["users"].count() == left
        db["users"].delete_many({})
        broken = False
        assert [m.version for m in db.migrate(steps)] == [2, 3]
        assert db["users"].count() == 2
        db.drop()


def test_a_conflict_in_a_transaction(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        users = cluster["shop"]["users"]
        users.insert_one({"_id": 1, "n": 0})

        def up(db: Any) -> None:
            db["users"].update_one({"_id": 1}, {"$inc": {"n": 1}})
            users.update_one({"_id": 1}, {"$inc": {"n": 10}})  # somebody else

        with pytest.raises(WriteConflict):
            cluster["shop"].migrate([Migration(1, "x", up, transaction=True)])
        assert cluster["shop"].migrations() == []
        assert users.find_one({"_id": 1}) == {"_id": 1, "n": 10}


def test_many_threads_at_once(tmp_path: Path) -> None:
    """As when a web server starts its workers."""

    def slow(db: Any) -> None:
        time.sleep(0.05)
        add_user(db)

    steps = [Migration(1, "x", slow), Migration(2, "y", slow, transaction=True)]
    results: list[Any] = []
    with create(tmp_path / "c") as cluster:
        threads = [
            threading.Thread(target=lambda: results.append(cluster["shop"].migrate(steps)))
            for _ in range(8)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert sorted(map(len, results)) == [0] * 7 + [2]
        assert cluster["shop"]["users"].count() == 2


# --- asyncio ----------------------------------------------------------------------------------


async def async_user(db: senorita.AsyncDatabase) -> None:
    await db["users"].insert_one({"name": "async"})


async def test_async_functions(tmp_path: Path) -> None:
    steps = [
        Migration(1, "async", async_user),
        Migration(2, "async, in a transaction", async_user, transaction=True),
        Migration(3, "sync", add_user),
        Migration(4, "an index", index),
    ]
    config = senorita.Config(encryption="none", max_concurrent_ops=1)
    async with senorita.open_async(tmp_path / "c", create=True, config=config) as cluster:
        db = cluster["shop"]
        assert [m.version for m in await db.migrate(steps)] == [1, 2, 3, 4]
        assert await db.migrate(steps) == []
        assert [m.version for m in await db.migrations()] == [1, 2, 3, 4]
        assert await db["users"].count() == 3

        async def fail(db: senorita.AsyncDatabase) -> None:
            await async_user(db)
            raise RuntimeError("halfway")

        with pytest.raises(RuntimeError, match="halfway"):
            await db.migrate([*steps, Migration(5, "bad", fail, transaction=True)])
        assert await db["users"].count() == 3


async def test_async_at_the_same_time() -> None:
    import asyncio

    async with senorita.open_async() as cluster:
        names = [f"db{n}" for n in range(60)]  # more than there are threads
        steps = [Migration(1, "x", async_user), Migration(2, "y", async_user, transaction=True)]
        tasks = []
        async with asyncio.TaskGroup() as group:
            for name in names:
                tasks += [group.create_task(cluster[name].migrate(steps)) for _ in range(2)]
                await asyncio.sleep(0)  # making them all in one step blocks the loop
        assert sorted(len(task.result()) for task in tasks) == [0] * 60 + [2] * 60
        for name in names:
            assert await cluster[name]["users"].count() == 2


def test_async_functions_need_the_async_api(cluster: senorita.Cluster) -> None:
    # The second one hides it. The result would never be awaited, and the
    # migration would count as applied.
    hidden = Migration(1, "x", lambda db: async_user(db))
    with pytest.raises(ValidationError, match="must be an async def"):
        cluster["shop"].migrate([hidden])
    assert cluster["shop"].migrations() == []
    with senorita.open_cluster() as plain, pytest.raises(ValidationError, match="open_async"):
        plain["shop"].migrate([Migration(1, "x", async_user)])
