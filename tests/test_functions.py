"""Functions that change the database: ``@db.transaction``, ``@db.<collection>.update``
and ``@db.<collection>.rule`` (M7 design, step 7b)."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import datetime as dt
import functools
import io
import logging
import random
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from hypothesis import event, given
from hypothesis import strategies as st

import senorita
import senorita.asyncio
from senorita import (
    DuplicateKeyError,
    F,
    InvalidOperation,
    NotFound,
    Record,
    ResourceLimitExceeded,
    TransactionExpired,
    ValidationError,
    WriteConflict,
    trusted,
)
from senorita._client import _async_functions as async_module
from senorita._client import cluster as cluster_module
from senorita._client.main import MainDatabase
from senorita._client.records import Draft

from ._async_bridge import Bridge, SyncCluster, SyncDatabase, assert_loop_never_blocked
from .conftest import DISK_CONFIG

PRODUCTS = [
    {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
    {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office"]},
    {"name": "Mug", "price": 8, "stock": 0, "tags": []},
    {"name": "Poster", "price": 12.5, "stock": 40},
]


@pytest.fixture(params=["memory", "btree", "memory-async", "btree-async"])
def db(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[senorita.Database]:
    """Products by their name, and accounts. The functions of a test also run as
    async functions, in threads (see ``Bridge.asynchronous()``)."""
    engine, _, api = request.param.partition("-")
    if api and request.node.get_closest_marker("sync_only"):
        pytest.skip("tests the sync API only")
    folder: Path | str = ":memory:" if engine == "memory" else tmp_path / "data"
    with _for_asyncio(folder) if api else senorita.open(folder, config=DISK_CONFIG) as db:
        db.create_collection("products", key="name")
        db.products.add(PRODUCTS)
        db.create_collection("accounts", key="name")
        db.accounts.add([{"name": "Asha", "balance": 500}, {"name": "Ravi", "balance": 100}])
        yield db
        assert db.cluster.check(deep=True)["ok"]


@contextlib.contextmanager
def _for_asyncio(folder: Path | str) -> Iterator[Any]:
    bridge = Bridge()
    try:
        opened = bridge.run(senorita.asyncio.open(folder, config=DISK_CONFIG))
        yield SyncDatabase(SyncCluster(bridge, opened.cluster), opened)
        bridge.run(opened.close())
    finally:
        bridge.close()
    assert_loop_never_blocked(bridge.slow)


def stored(db: senorita.Database, name: str = "Desk lamp") -> dict[str, Any]:
    """A product, read by a thread that belongs to no transaction."""
    with ThreadPoolExecutor(1) as pool:
        found = pool.submit(db.products.get, name).result()
    assert found is not None
    return found.copy()


def commits(db: senorita.Database) -> int:
    return int(db.cluster.metrics()["commits"]["done"])


# --- @db.transaction ----------------------------------------------------------------------


def test_a_transaction(db: senorita.Database) -> None:
    @db.transaction
    def transfer(sender: str, receiver: str, amount: int) -> str:
        """Move money."""
        taken = db.accounts.where(t"balance >= {amount}", name=sender)
        if not taken.update(t"balance -= {amount}"):
            raise ValueError("not enough")
        assert db.accounts.where(name=receiver).update(t"balance += {amount}") == 1
        return f"{sender} to {receiver}"

    before = commits(db)
    assert transfer("Asha", "Ravi", amount=200) == "Asha to Ravi"
    assert commits(db) == before + 1
    assert db.accounts.distinct("balance") == [300]
    with pytest.raises(ValueError, match="not enough"):
        transfer("Asha", "Ravi", 1000)
    with pytest.raises(AssertionError):
        transfer("Asha", "Nobody", 1)  # the first half of it is undone
    assert db.accounts.distinct("balance") == [300]
    assert (transfer.__name__, transfer.__doc__) == ("transfer", "Move money.")


def test_everything_that_a_function_does_takes_part(db: senorita.Database, tmp_path: Path) -> None:
    def everything(database: senorita.Database) -> list[Any]:
        products = database.products
        return [
            products.add(name="Pen", price=2).name,
            products.insert_one({"name": "Ink", "price": 4}).inserted_id,
            products.insert_many([{"name": "Cup"}]).inserted_ids,
            products.where(name="Pen").update(price=3),
            products.update_many({"price": 4}, {"$inc": {"price": 1}}).modified_count,
            products.replace_one({"name": "Cup"}, {"price": 9}).matched_count,
            products.find_one_and_update({"name": "Cup"}, t"price += 1"),
            products.delete_one({"name": "Poster"}).deleted_count,
            products.where(name="Mug").delete(),
            products.count(),
            products.sum("price"),
            [r["name"] for r in products.find(F.price < 100, sort="name")],
            products.aggregate([{"$count": "n"}]).to_list(),
            products.import_ndjson(io.StringIO('{"name": "Book"}\n')).inserted,
            products.export_ndjson(io.StringIO()),
            products.stats()["records"],
            products.exists(),
            database.create_collection("notes", key="id").name,
            database["notes"].add(text="x").text,
            database.notes.rename("remarks").count(),
            database.list_collections(),
            database.drop_collection("remarks"),
            database.stats()["records"],
            database.accounts.truncate(),
        ]

    handles = [lambda: db, lambda: db.cluster["main"], lambda: db.cluster.database("main")]
    if isinstance(db, senorita.Database):
        handles.append(lambda: senorita.Database(db.cluster, "main"))
    before = {name: list(db[name]) for name in db.list_collections()}
    answers = []
    for handle in handles:

        @db.transaction
        def work(handle: Callable[[], senorita.Database] = handle) -> None:
            answers.append(everything(handle()))
            if isinstance(db, senorita.Database):  # the others are asked in another thread
                assert "in a transaction" in repr(handle())
            raise KeyError("enough")

        with pytest.raises(KeyError):
            work()
        assert {name: list(db[name]) for name in db.list_collections()} == before
    assert answers == [answers[0]] * len(handles)

    @db.transaction
    def another_database() -> None:
        db.cluster["other"].things.add(name="x")
        raise KeyError

    with pytest.raises(KeyError):
        another_database()
    assert db.cluster.list_databases() == ["main"]
    assert "in a transaction" not in repr(db)


def test_a_transaction_reads_one_moment(db: senorita.Database) -> None:
    @db.transaction
    def read() -> tuple[Any, ...]:
        first = db.products.sum("stock")
        with ThreadPoolExecutor(1) as pool:  # somebody else
            pool.submit(db.products.where(name="Mug").update, stock=1000).result()
        return first, db.products.sum("stock"), db.products.get("Mug")

    first, second, mug = read()
    assert first == second == 55
    assert mug.stock == 0
    assert db.products.sum("stock") == 1055


def test_functions_that_are_called_from_a_function(db: senorita.Database) -> None:
    @db.transaction
    def note(text: str, *, fails: bool = False) -> str:
        db.notes.add(text=text)
        if fails:
            raise KeyError(text)
        return text

    @db.transaction
    def outer(*, fails: bool) -> list[str]:
        db.notes.add(text="first")
        note("second")
        with contextlib.suppress(KeyError):
            note("third", fails=True)  # only its own part is undone
        note("fourth")
        assert db.notes.distinct("text") == ["first", "fourth", "second"]
        assert db.products.where(name="Mug").delete() == 1
        with contextlib.suppress(KeyError):
            note("fifth", fails=True)
        if fails:
            raise ValueError("no")
        return db.notes.distinct("text")

    before = commits(db)
    with pytest.raises(ValueError, match="no"):
        outer(fails=True)
    assert db.notes.count() == 0
    assert db.products.count() == 4
    assert commits(db) == before
    assert outer(fails=False) == ["first", "fourth", "second"]
    assert commits(db) == before + 1
    assert db.notes.distinct("text") == ["first", "fourth", "second"]
    assert db.products.count() == 3


KEYS = st.integers(0, 4)
VALUES = st.integers(0, 3)
Step = tuple[Any, ...]


@st.composite
def programs(draw: st.DrawFn, depth: int = 0) -> list[Step]:
    """What a function does: change records, and call others that do."""
    simple = [
        st.tuples(st.just("put"), KEYS, VALUES),
        st.tuples(st.just("delete"), KEYS),
        st.tuples(st.just("edit"), KEYS, VALUES),
    ]
    if depth == 3:
        return draw(st.lists(st.one_of(simple), max_size=2))
    inner = programs(depth + 1)
    calls = [
        st.tuples(st.just("call"), inner, st.booleans()),
        st.tuples(st.just("edit all"), VALUES, inner, st.booleans(), st.booleans()),
    ]
    return draw(st.lists(st.one_of(*calls, *simple), max_size=4))


@given(programs())
def test_nested_functions_against_a_model(program: list[Step]) -> None:
    """Functions in functions, some of which fail and are caught: what is stored
    is what a dict says that gets a copy back after each failure."""
    db = senorita.open(":memory:")
    db.create_collection("items", key="k")
    db.items.create_index("v")
    model = {0: 0, 1: 1, 2: 2}
    db.items.add([{"k": key, "v": value} for key, value in model.items()])
    calls: list[list[int]] = []
    clashes: list[int] = []

    class Fails(Exception):
        pass

    def call(function: Callable[..., Any], *args: Any) -> None:
        nonlocal model
        before = dict(model)
        try:
            function(*args)
        except Fails:
            event("a function failed")
            model = before

    @db.items.update
    def edit(item: Any, value: int) -> None:
        item.v = value

    @db.items.update
    def edit_and_run(item: Any, value: int, inner: list[Step], fails: bool) -> None:
        calls[-1].append(item.k)
        was = model[item.k]
        assert item == {"k": item.k, "v": was}  # as it is by now
        item.v = value
        call(run, inner, fails)
        now = model.get(item.k)
        if now is None:
            event("the function has deleted its record")
        elif value != was:
            if now != was:
                event("the function has stored its record itself")
                clashes.append(item.k)
            model[item.k] = value

    @db.transaction
    def run(todo: list[Step], fails: bool) -> None:
        nonlocal model
        for what, *args in todo:
            if what == "put":
                key, value = args
                db.items.replace_one({"k": key}, {"v": value}, upsert=True)
                model[key] = value
            elif what == "delete":
                (key,) = args
                assert db.items.where(k=key).delete() == (key in model)
                model.pop(key, None)
            elif what == "edit":
                key, value = args
                if key in model:
                    edit(key, value)
                    model[key] = value
                else:
                    with pytest.raises(NotFound):
                        edit(key, value)
            elif what == "call":
                call(run, *args)
            else:
                value, inner, fails_too, in_order = args
                before = dict(model)
                calls.append([])
                everything = db.items.sort("-k").all() if in_order else db.items.all()
                try:
                    count = edit_and_run(everything, value, inner, fails_too)
                except InvalidOperation:
                    event("so all of it was undone")
                    assert clashes.pop() == calls[-1][-1]
                    model = before
                else:
                    assert count == len(calls[-1])
                    assert set(calls[-1]) <= set(before)
                assert not clashes
                handed_out = calls.pop()
                assert handed_out == sorted(set(handed_out), reverse=in_order)
            assert {item.k: item.v for item in db.items} == model
        if fails:
            raise Fails

    run(program, False)
    assert {item.k: item.v for item in db.items} == model
    assert db.cluster.check(deep=True)["ok"]


def test_what_was_undone_takes_no_room_in_the_transaction() -> None:
    with senorita.open(":memory:", max_write_set="1MiB") as db:

        @db.transaction
        def part() -> None:
            db.notes.add(text="x" * 300_000)
            raise ValueError("no")

        @db.transaction
        def whole() -> None:
            for _ in range(10):
                with pytest.raises(ValueError, match="no"):
                    part()
            db.notes.add(text="y")

        whole()
        assert db.notes.count() == 1


@pytest.mark.sync_only
def test_threads_that_a_function_starts_do_not_take_part(db: senorita.Database) -> None:
    seen: list[Any] = []

    def elsewhere() -> None:
        seen.append(db.products.get("Pen"))
        db.notes.add(text="from a thread")

    @db.transaction
    def work(inherits: bool) -> None:
        db.products.add(name="Pen")
        # Free-threaded Python gives a new thread a copy of the context.
        context = contextvars.copy_context() if inherits else contextvars.Context()
        thread = threading.Thread(target=context.run, args=(elsewhere,))
        thread.start()
        thread.join()
        raise KeyError

    for inherits in (False, True):
        with pytest.raises(KeyError):
            work(inherits)
    assert seen == [None, None]
    assert db.notes.count() == 2  # they were not undone


def test_a_function_that_has_returned_is_over(db: senorita.Database) -> None:
    kept: list[contextvars.Context] = []

    @db.transaction
    def work() -> None:
        kept.append(contextvars.copy_context())  # as asyncio does for a callback
        db.products.add(name="Pen")

    work()
    db.products.where(name="Pen").delete()
    assert kept[0].run(db.products.get, "Pen") is None
    kept[0].run(db.products.add, name="Ink")
    assert db.products.get("Ink") is not None


@pytest.mark.sync_only
def test_tasks_that_a_function_starts_do_not_take_part(db: senorita.Database) -> None:
    async def in_a_task() -> Any:
        return db.products.get("Pen")

    @db.transaction
    def work() -> None:
        db.products.add(name="Pen")
        with pytest.raises(InvalidOperation, match="this task was started in 'work', which is a"):
            asyncio.run(in_a_task())
        assert db.products.get("Pen") is not None
        with db.cluster.transaction() as txn:  # one of its own
            assert asyncio.run(in_another(txn["main"])) is None

    async def in_another(database: senorita.Database) -> Any:
        return database.products.get("Pen")

    @db.transaction
    def ink() -> Any:
        db.products.add(name="Ink")
        return db.products.get("Ink")

    async def in_a_loop() -> Any:
        return ink()  # the task that began it takes part

    work()
    assert asyncio.run(in_a_loop()).name == "Ink"


def test_transactions_begun_by_hand_stay_separate(db: senorita.Database) -> None:
    @db.transaction
    def work() -> int:
        db.notes.add(text="inside")
        return db.notes.count()

    with db.cluster.transaction() as txn:
        txn["main"].notes.add(text="by hand")
        assert work() == 1  # it commits on its own
        assert db.notes.count() == 1
        assert txn["main"].notes.distinct("text") == ["by hand"]
        txn.rollback()
    assert db.notes.distinct("text") == ["inside"]

    @db.transaction
    def around() -> None:
        with db.cluster.transaction() as txn:
            txn["main"].notes.add(text="by hand")
            assert db.notes.count() == 1
        assert db.notes.count() == 1  # as when it began
        raise KeyError

    with pytest.raises(KeyError):
        around()
    assert db.notes.distinct("text") == ["by hand", "inside"]


def test_functions_of_a_transaction_begun_by_hand(db: senorita.Database) -> None:
    """As in a migration, whose ``up`` gets a handle of its transaction."""
    with db.cluster.transaction() as txn:
        shop = txn["main"]

        @shop.products.update
        def double(product: Any, fails: bool = False) -> None:
            shop.notes.add(text=product.name, price=shop.products.sum("price"))
            product.price *= 2
            if fails:
                raise KeyError

        assert double(t"price < 40") == 3
        with pytest.raises(KeyError):
            double("Office chair", True)
        assert shop.notes.sum("price") == 175.5 + 210.5 + 218.5  # each sees the ones before
        assert db.notes.count() == 0
    assert db.products.sum("price") == 120 + 2 * 55.5
    assert db.notes.count() == 3

    def up(shop: senorita.Database) -> None:
        @shop.products.update
        def cents(product: Any) -> None:
            product.price = round(product.price * 100)

        cents(shop.products.all())

    db.migrate([senorita.Migration(1, "cents", up, transaction=True)])
    assert db.products.get("Office chair").price == 12000


def test_what_cannot_be_done_in_a_transaction(db: senorita.Database) -> None:
    @db.transaction
    def run(what: Callable[[], Any]) -> None:
        what()

    for what, message in (
        (lambda: db.products.create_index("price"), "indexes cannot be created"),
        (lambda: db.products.drop_index("price_1"), "indexes cannot be"),
        (lambda: db.migrate([]), "migrations cannot run inside a transaction"),
    ):
        with pytest.raises(InvalidOperation, match=message):
            run(what)


def test_a_transaction_that_takes_too_long(tmp_path: Path) -> None:
    config = DISK_CONFIG.with_overrides(max_txn_duration=0.05)
    with senorita.open(tmp_path / "data", config=config) as db:

        @db.transaction
        def slow() -> None:
            db.notes.add(text="x")
            time.sleep(0.1)
            db.notes.add(text="y")

        with pytest.raises(TransactionExpired):
            slow()
        assert db.notes.count() == 0


def test_what_a_function_returns_can_be_used_later(db: senorita.Database) -> None:
    db.products.add([{"name": f"p{n}", "price": 50 + n} for n in range(5000)])

    @db.transaction
    def cheap() -> Any:
        db.products.add(name="Pen", price=1)
        started = iter(db.products.all())
        next(started)
        return db.products.where(t"price < 10"), iter(db.products.all()), started

    selection, unread, started = cheap()
    assert selection.count() == 2
    assert len(list(unread)) == 5005  # it begins now
    with pytest.raises(InvalidOperation, match="the transaction is over"):
        list(started)


@pytest.mark.sync_only
def test_what_can_stand_below_the_line(db: senorita.Database) -> None:
    async def asynchronous() -> None: ...

    def generator() -> Iterator[int]:
        yield 1

    async def both() -> Any:
        yield 1

    lines: list[Callable[..., Any]] = [db.transaction, db.products.update, db.products.rule]
    for line in lines:
        for wrong, message in (
            (asynchronous, "'asynchronous' is an async function. For these, begin with: from sen"),
            (functools.partial(asynchronous), "is an async function"),
            (both, "'both' is an async function"),
            (generator, "'generator' is a generator, which goes on after the transaction is over"),
            (int, "stands in the line above a function, without brackets behind it"),
        ):
            with pytest.raises(ValidationError, match=message):
                line(wrong)
    with pytest.raises(ValidationError, match=r"with block, use db.cluster.transaction\(\)"):
        db.transaction()
    with pytest.raises(ValidationError, match=r"@db.products.rule stands in the line above"):
        db.products.rule()
    with pytest.raises(ValidationError, match="this would change every record of products"):
        db.products.update()

    @db.transaction
    def hidden() -> Any:
        db.notes.add(text="x")
        return asynchronous()

    with pytest.raises(InvalidOperation, match="'hidden' gave back a coroutine"):
        hidden()
    assert db.notes.count() == 0


# --- conflicts ----------------------------------------------------------------------------


def interfere(db: senorita.Database, name: str = "Desk lamp") -> None:
    """Somebody else changes a product."""
    with ThreadPoolExecutor(1) as pool:
        pool.submit(db.products.where(name=name).update, t"seen = 1; stock += 1").result()


def test_a_function_runs_again_after_a_conflict(db: senorita.Database) -> None:
    runs: list[int] = []

    @db.products.update
    def sell(product: Any, pieces: int) -> int:
        runs.append(product.stock)
        product.stock -= pieces
        db.orders.add(product=product.name, pieces=pieces)
        if len(runs) < 3:
            interfere(db)
        return len(runs)

    assert sell("Desk lamp", 2) == 3
    assert runs == [12, 13, 14]  # each time with the record as it is
    assert stored(db)["stock"] == 12
    assert db.orders.count() == 1


def test_a_function_that_only_looks_at_its_record(db: senorita.Database) -> None:
    """What it decides by the record has to hold when it is stored."""
    runs: list[int] = []

    @db.products.update
    def reserve(product: Any) -> None:
        runs.append(product.stock)
        if product.stock < 13:
            db.orders.add(product=product.name)
        if len(runs) == 1:
            interfere(db)

    reserve("Desk lamp")
    assert runs == [12, 13]
    assert db.orders.count() == 0

    @db.products.update
    def look(product: Any) -> int:
        interfere(db)
        return int(product.stock)

    assert look("Desk lamp") == 13  # it stores nothing, so nothing conflicts


def test_what_a_function_finds_out_for_another_one(db: senorita.Database) -> None:
    """It writes nothing, but the one that called it does, by what it said."""
    runs: list[int] = []

    @db.products.update
    def stock_of(product: Any) -> int:
        return int(product.stock)

    @db.transaction
    def reserve(name: str) -> None:
        runs.append(stock_of(name))
        if runs[-1] < 13:
            db.orders.add(product=name)
        if len(runs) == 1:
            interfere(db)

    reserve("Desk lamp")
    assert runs == [12, 13]
    assert db.orders.count() == 0


def test_a_function_that_only_looks_at_some_of_many_records(db: senorita.Database) -> None:
    """The same holds for each of many, if it writes something when it has seen it."""
    runs: list[str] = []
    changed = ["Desk lamp", "Mug"]

    @db.products.update
    def reserve(product: Any) -> None:
        runs.append(product.name)
        if product.name == "Mug":
            db.orders.add(product=product.name, stock=product.stock)
        if product.name == "Poster" and changed:
            interfere(db, changed.pop())

    assert reserve(db.products.sort("name").all()) == 4
    # Once more, because the mug was changed. It wrote nothing for the lamp, whose
    # change in the second round makes no difference.
    assert runs == ["Desk lamp", "Mug", "Office chair", "Poster"] * 2
    assert [order.stock for order in db.orders] == [1]


def test_an_endless_conflict_is_an_error_in_the_end(
    db: senorita.Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cluster_module, "FUNCTION_ALONE", 0.02)
    monkeypatch.setattr(cluster_module, "_backoff", lambda attempt: None)
    monkeypatch.setattr(async_module, "FUNCTION_ALONE", 0.02)
    runs = 0

    @db.products.update
    def sell(product: Any) -> None:
        nonlocal runs
        runs += 1
        interfere(db)  # another thread, for which it waits even when it runs alone
        product.stock -= 1

    began = time.monotonic()
    with pytest.raises(WriteConflict):
        sell("Desk lamp")
    assert runs == 10
    assert time.monotonic() - began < 10
    assert stored(db)["stock"] == 22
    db.products.where(name="Mug").update(stock=1)  # the gate is open again


def test_many_at_the_same_record(tmp_path: Path) -> None:
    """All of them succeed, however many there are."""
    with senorita.open(tmp_path / "data", config=DISK_CONFIG) as db:
        db.create_collection("products", key="name")
        db.products.add(name="Mug", stock=1000)
        start = threading.Barrier(60)

        @db.products.update
        def sell(product: Any, pieces: int) -> None:
            product.stock -= pieces
            db.orders.add(product=product.name, pieces=pieces)

        @db.transaction
        def sell_two() -> None:
            db.products.where(name="Mug").update(t"stock -= 2")
            db.orders.add(product="Mug", pieces=2)

        def by_hand(txn: senorita.Transaction) -> None:
            txn["main"].products.where(name="Mug").update(t"stock -= 3")
            txn["main"].orders.add(product="Mug", pieces=3)

        def work(number: int) -> None:
            start.wait()
            if number % 3 == 0:
                sell("Mug", 1)
            elif number % 3 == 1:
                sell_two()
            else:
                db.cluster.run_transaction(by_hand)

        with ThreadPoolExecutor(60) as pool:
            list(pool.map(work, range(60)))
        assert db.orders.count() == 60
        assert db.orders.sum("pieces") == 20 * (1 + 2 + 3)
        assert db.products.get("Mug").stock == 1000 - 120


def test_a_hot_record_does_not_keep_others_out(tmp_path: Path) -> None:
    with senorita.open(tmp_path / "data", config=DISK_CONFIG) as db:
        db.counters.add(id="hot", n=0)
        done = threading.Event()

        @db.counters.update
        def count(counter: Any) -> None:
            counter.n += 1

        def hammer() -> int:
            times = 0
            while not done.is_set():
                count("hot")
                times += 1
            return times

        with ThreadPoolExecutor(12) as pool:
            hammers = [pool.submit(hammer) for _ in range(12)]
            time.sleep(0.2)
            longest = 0.0
            for n in range(50):
                began = time.monotonic()
                db.notes.add(id=f"n{n}")
                longest = max(longest, time.monotonic() - began)
            done.set()
            times = sum(future.result() for future in hammers)
        assert db.counters.get("hot").n == times
        assert longest < 5  # as long as somebody may run alone


def test_running_alone_ends_after_a_while(
    db: senorita.Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A function that waits for another thread's write does not wait for ever."""
    monkeypatch.setattr(cluster_module, "FUNCTION_ALONE", 0.2)
    monkeypatch.setattr(async_module, "FUNCTION_ALONE", 0.2)
    runs = 0

    @db.products.update
    def sell(product: Any) -> None:
        nonlocal runs
        runs += 1
        if runs < 5:
            interfere(db)
        else:  # it runs alone by now
            with ThreadPoolExecutor(1) as pool:
                pool.submit(db.notes.add, text="from a thread").result()
        product.stock -= 1

    sell("Desk lamp")
    assert runs == 5
    assert db.notes.count() == 1
    assert stored(db)["stock"] == 15


# --- @db.<collection>.update --------------------------------------------------------------


def test_which_records_a_function_gets(db: senorita.Database) -> None:
    calls: list[tuple[Any, ...]] = []

    @db.products.update
    def note(product: Any, *args: Any, **kwargs: Any) -> str:
        calls.append((product.name, *args, *sorted(kwargs.items())))
        return product.name

    def names() -> list[Any]:
        got = [call[0] for call in calls]
        calls.clear()
        return got

    assert note("Mug", 1, 2, a=3) == "Mug"
    assert calls == [("Mug", 1, 2, ("a", 3))]
    names()
    assert note(product="Mug", a=3) == "Mug"
    assert calls == [("Mug", ("a", 3))]
    names()
    for record in (db.products.get("Mug"), db.products.find_one({"name": "Mug"}), {"name": "Mug"}):
        assert note(record) == "Mug"
        assert names() == ["Mug"]
    assert note(t"price < {30}") == 2
    assert sorted(names()) == ["Mug", "Poster"]
    assert note(F.price < 30) == 2
    assert note(db.products.where(t"price < 30").sort("-price")) == 2
    assert names()[2:] == ["Poster", "Mug"]
    assert note(db.products.all().sort("price").skip(1).limit(2)) == 2
    assert names() == ["Poster", "Desk lamp"]
    assert note(db.cluster["main"].products.all()) == 4
    names()
    assert note(db.products.all().limit(0)) == note(t"price < 0") == 0
    assert names() == []


def test_mistakes_with_the_first_argument(db: senorita.Database) -> None:
    called = False

    @db.products.update
    def touch(product: Any, n: int = 0) -> None:
        nonlocal called
        called = True

    for what, error, message in (
        ("Nothing", NotFound, "products has no record with this key$"),
        ("price < 5", NotFound, r'\(For a condition, put a t before the quotes: t"price'),
        ("'x' in tags", NotFound, "put a t before the quotes"),
        (db.products, ValidationError, r"every record of products. .* db.products.all\(\) if you"),
        (db.products.sort("name").limit(1), ValidationError, "this would change every record"),
        (db.accounts.all(), ValidationError, "got a selection of accounts"),
        (db.cluster["other"].products.all(), ValidationError, "got a selection of products"),
        ({"price": 5}, ValidationError, "no field 'name', which is the key of products"),
        ({"name": trusted({"$ne": ""})}, ValidationError, "name must be a str"),
        ({"name": {"$ne": ""}}, ValidationError, "name must be a str"),
        (["Mug", "Poster"], ValidationError, "name must be a str"),
        (None, ValidationError, "name must be a str"),
        (True, ValidationError, "name must be a str"),
        (t"price <", ValidationError, "price <"),
        (t"price < stock", ValidationError, "is a field here, too"),
    ):
        with pytest.raises(error, match=message):
            touch(what)
    with pytest.raises(ValidationError, match=r"touch\(\) needs a record first"):
        touch()
    with pytest.raises(ValidationError, match=r"touch\(\) needs a record first"):
        touch(n=5)
    with pytest.raises(NotFound):
        db.nowhere.update(touch.__wrapped__)("Mug")
    assert db.nowhere.update(touch.__wrapped__)(t"price < 5") == 0
    assert not called
    with pytest.raises(TypeError, match="unexpected keyword"):
        touch("Mug", pieces=5)


def test_what_a_function_gives_back(db: senorita.Database) -> None:
    @db.products.update
    def restock(product: Any, pieces: int, deletes: bool = False) -> Any:
        product.stock += pieces
        product.size = {"w": 1}
        if deletes:
            db.products.where(name=product.name).delete()
        return product

    lamp = restock("Desk lamp", 5)
    assert type(lamp) is Record
    assert lamp == stored(db)
    assert (lamp.stock, lamp.size.w) == (17, 1)
    with pytest.raises(AttributeError, match="this is a copy"):
        lamp.stock = 5  # it would come too late
    assert restock("Mug", 5, deletes=True).stock == 5
    assert db.products.get("Mug") is None
    assert restock("Desk lamp", 0) == lamp  # nothing has changed


def test_the_ways_to_change_a_record(db: senorita.Database) -> None:
    def changed(change: Callable[[Any], Any]) -> dict[str, Any]:
        db.products.all().delete()
        db.products.add(
            name="Lamp", price=35, tags=["a", "b"], size={"w": 1, "in": {"cm": 2}}, parts=[{"n": 1}]
        )
        db.products.update(change)("Lamp")
        found = stored(db, "Lamp")
        del found["name"]
        return found

    def nested(product: Any) -> None:
        product.size.w += 1
        product.size.in_cm = 5
        product.size["in"].cm *= 10
        product.parts[0].n = 7
        product.parts.append({"n": 8})
        product.tags.remove("a")
        product.tags += ["c", "d"]

    def fields(product: Any) -> None:
        del product.price
        del product["tags"]
        product.color = "red"
        product["on sale"] = True
        product.size = {"h": {"cm": 3}}
        product.size.h.cm += 1  # what was put in works as the rest does
        product.parts = [{"n": 1}, [{"n": 2}]]
        product.parts[1][0].n = 3

    def as_a_dict(product: Any) -> None:
        assert product.pop("price") == 35
        assert product.pop("nothing", 5) == 5
        assert product.setdefault("price", {"a": 1}).a == 1
        assert product.setdefault("price", 9) == {"a": 1}
        product.update({"tags": []}, size={"w": {"x": 1}})
        product.size.w.x = 2
        product |= {"parts": None}
        assert product == {
            "name": "Lamp",
            "price": {"a": 1},
            "tags": [],
            "size": {"w": {"x": 2}},
            "parts": None,
        }

    def everything(product: Any) -> None:
        name = product.name
        product.clear()
        product.update(name=name, items=(1, 2), when=dt.date(2026, 1, 1))
        with pytest.raises(AttributeError, match="every dict has a method 'items'"):
            product.items = []
        product["items"] = [*product["items"], 3]

    assert changed(nested) == {
        "price": 35,
        "tags": ["b", "c", "d"],
        "size": {"w": 2, "in": {"cm": 20}, "in_cm": 5},
        "parts": [{"n": 7}, {"n": 8}],
    }
    assert changed(fields) == {
        "size": {"h": {"cm": 4}},
        "parts": [{"n": 1}, [{"n": 3}]],
        "color": "red",
        "on sale": True,
    }
    assert changed(as_a_dict) == {
        "size": {"w": {"x": 2}},
        "parts": None,
        "price": {"a": 1},
        "tags": [],
    }
    assert changed(everything) == {"items": [1, 2, 3], "when": dt.date(2026, 1, 1)}


def test_parts_of_another_record(db: senorita.Database) -> None:
    """What comes from a stored record refuses changes there, and is the function's
    own once it is in the record that it changes."""
    db.products.add(
        name="Set", size={"w": 1, "in": {"cm": 2}}, tags=["a", "b"], parts=[{"n": 1}, [1]]
    )
    other = db.products.get("Set")
    lines = db.products.where(name="Set").first()

    @db.products.update
    def take(product: Any) -> None:
        product.size = other.size
        product.size.w += 1
        product.size["in"].cm = 5
        product.tags = other.tags
        product.tags.append("c")
        product.parts = lines.parts
        product.parts[0].n = 7
        product.parts[1].append(2)
        product.all = other
        product.all.name = "copy"
        product.both = [other.size, other.tags]
        product.both[0].w = 9
        product.both[1].remove("a")
        product.update(again=other.size)
        product.again.w = 8

    take("Mug")
    found = stored(db, "Mug")
    assert found["size"] == {"w": 2, "in": {"cm": 5}}
    assert found["tags"] == ["a", "b", "c"]
    assert found["parts"] == [{"n": 7}, [1, 2]]
    assert found["all"] == {**stored(db, "Set"), "name": "copy"}
    assert found["both"] == [{"w": 9, "in": {"cm": 2}}, ["b"]]
    assert found["again"] == {"w": 8, "in": {"cm": 2}}
    assert other == stored(db, "Set")  # it is as it was

    @db.products.update
    def deep(product: Any) -> None:
        for _ in range(200):
            product.all = {"in": product.all}
            product.all = Record(product.all)

    with pytest.raises((ValidationError, ResourceLimitExceeded)):
        deep("Mug")


def test_a_mistyped_field(db: senorita.Database) -> None:
    def wrong(what: Callable[[Any], Any], message: str) -> None:
        with pytest.raises(AttributeError, match=message) as caught:
            db.products.update(what)("Desk lamp")
        assert isinstance(caught.value.obj, dict)

    wrong(lambda p: p.stokc, "this record has no field 'stokc'")
    wrong(lambda p: p.__delattr__("stokc"), "this record has no field 'stokc'")
    draft = Draft({"stock": 5})
    assert "stock" in dir(draft)
    assert (repr(draft), type(draft.copy()), draft.copy()) == ("{'stock': 5}", dict, {"stock": 5})
    assert deepcopy(draft) == draft


values: st.SearchStrategy[Any] = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(-9, 9), st.text("ab", max_size=2)),
    lambda inner: st.one_of(
        st.lists(inner, max_size=3), st.dictionaries(st.sampled_from("abc"), inner, max_size=3)
    ),
    max_leaves=8,
)
fields = st.dictionaries(st.sampled_from("abcd"), values, max_size=4)


@given(fields, st.lists(st.tuples(st.lists(st.sampled_from("abcd"), max_size=3), values)))
def test_a_draft_is_a_dict(start: dict[str, Any], edits: list[tuple[list[str], Any]]) -> None:
    """Any change through attributes gives what the same change gives in dicts, and
    what is stored is that."""
    db = senorita.open(":memory:")
    db.items.add(id="x", **deepcopy(start))

    def change(record: Any, attributes: bool) -> None:
        for path, value in edits:
            place = record
            for name in path[:-1]:
                if isinstance(place, dict) and isinstance(place.get(name), dict):
                    place = getattr(place, name) if attributes else place[name]
            name = path[-1] if path else "d"
            if value is None and name in place:
                delattr(place, name) if attributes else place.pop(name)
            elif attributes:
                setattr(place, name, deepcopy(value))
            else:
                place[name] = deepcopy(value)

    @db.items.update
    def edit(item: Any) -> Any:
        change(item, True)
        assert item.copy() == item and type(item.copy()) is dict
        return item

    model = {"id": "x", **deepcopy(start)}
    change(model, False)
    assert edit("x") == model
    assert db.items.get("x") == model


@pytest.mark.parametrize("depth", [99, 101, 600, 5000])
@pytest.mark.parametrize("make", [lambda inner: [inner], lambda inner: {"a": inner}])
def test_a_value_that_is_nested_too_deeply(
    db: senorita.Database, make: Callable[[Any], Any], depth: int
) -> None:
    deep: Any = 1
    for _ in range(depth):
        deep = make(deep)

    @db.products.update
    def assign(product: Any) -> None:
        product.deep = deep

    @db.products.update
    def append(product: Any) -> None:
        product.deep = []
        product.deep.append(deep)

    if depth < 100:  # the record itself is a level, and so is the list
        assign("Desk lamp")
        assert db.products.get("Desk lamp").deep == deep
    else:
        with pytest.raises(ResourceLimitExceeded, match="nest"):
            assign("Desk lamp")
        assert "deep" not in db.products.get("Desk lamp")
    with pytest.raises(ResourceLimitExceeded, match="nest"):
        append("Desk lamp")


def test_a_list_that_holds_itself(db: senorita.Database) -> None:
    """Twice, so that following every way down would take forever."""
    circle: list[Any] = []
    circle += [circle, circle]

    @db.products.update
    def assign(product: Any) -> None:
        product.circle = circle

    @db.products.update
    def append(product: Any) -> None:
        product.circle = [1]
        product.circle.append(circle)

    @db.products.update
    def give_back(product: Any) -> Any:
        product.circle = [1]
        product.circle.append(circle)
        db.products.where(name=product.name).delete()
        return product

    for function in (assign, append, give_back):
        with pytest.raises(ResourceLimitExceeded, match="nest"):
            function("Desk lamp")
    with pytest.raises(ResourceLimitExceeded, match="nest"):
        db.products.where(name="Desk lamp").update(t"circle = {circle}; stock = 1")
    assert "circle" not in db.products.get("Desk lamp")


def test_nothing_is_written_if_nothing_changes(db: senorita.Database) -> None:
    @db.products.update
    def same(product: Any) -> None:
        product.price = product.price
        product.tags = [*product.get("tags", [])] or product.get("tags")
        if product.tags is None:
            del product.tags

    before = commits(db)
    assert same(db.products.all()) == 4
    same("Mug")
    assert commits(db) == before


def test_the_key_cannot_change(db: senorita.Database) -> None:
    for change in (
        lambda p: p.update(name="Lamp"),
        lambda p: p.pop("name"),
        lambda p: p.update(name=None),
        lambda p: p.clear(),
    ):
        with pytest.raises(ValidationError, match="'name' is the key of a record and cannot"):
            db.products.update(change)("Desk lamp")
    assert db.products.count() == 4
    db.create_collection("numbers", key="n")
    db.numbers.add(n=1, v=1)

    @db.numbers.update
    def as_a_float(number: Any) -> None:
        number.n = 1.0  # the same key
        number.v = 2

    as_a_float(1.0)
    assert repr(db.numbers.get(1)) == "{'n': 1, 'v': 2}"


def test_a_function_that_stores_its_record_itself(db: senorita.Database) -> None:
    @db.products.update
    def twice(product: Any, changes: bool) -> None:
        db.products.where(name=product.name).update(t"stock += 100")
        if changes:
            product.price = 1

    twice("Desk lamp", False)
    assert stored(db)["stock"] == 112
    with pytest.raises(InvalidOperation, match="One would overwrite the other"):
        twice("Desk lamp", True)
    assert stored(db)["stock"] == 112

    @db.products.update
    def delete(product: Any) -> None:
        product.price = 1
        db.products.where(name=product.name).delete()

    delete("Desk lamp")
    assert delete(db.products.all()) == 3
    assert db.products.count() == 0

    @db.products.update
    def drop(product: Any) -> None:
        product.price = 1
        db.products.drop()

    db.products.add([{"name": "a"}, {"name": "b"}])
    assert drop(db.products.all()) == 1
    assert not db.products.exists()


def test_changes_that_cannot_be_stored_are_an_error(db: senorita.Database) -> None:
    """They are stored before the next operation of the function, which may catch the
    error of its own operation, and nothing else."""
    db.products.create_index("code", unique=True)
    for number, product in enumerate(db.products):
        db.products.where(name=product.name).update(code=number)
    before = list(db.products)

    @db.products.update
    def change(product: Any, how: Callable[[str], Any]) -> None:
        if product.name == "Mug":
            product.code = 0  # which the lamp has
        else:
            product.seen = True
        with contextlib.suppress(DuplicateKeyError):
            how(product.name)

    @db.accounts.update
    def note(account: Any, name: str) -> None:
        account.last = name

    @db.transaction
    def order(name: str) -> None:
        db.orders.add(product=name)

    ways: list[Callable[[str], Any]] = [
        lambda name: db.orders.add(product=name),
        lambda name: db.orders.count(),
        lambda name: note("Asha", name),
        order,
    ]
    for how in ways:
        with pytest.raises(DuplicateKeyError, match="code"):
            change(db.products.all(), how)
        assert list(db.products) == before
        assert db.orders.count() == 0
        assert "last" not in db.accounts.get("Asha")


def test_a_function_sees_what_it_has_done_before(db: senorita.Database) -> None:
    """Each record comes as it is by then, also if another call has changed it, and
    everything that was changed before is stored."""
    db.items.add([{"id": f"{n:03}", "v": n} for n in range(200)])
    sums = []

    @db.items.update
    def add_up(item: Any) -> None:
        if item.v % 50 == 0:
            sums.append(db.items.sum("v"))
            db.items.where(id="199").update(t"v += 1000")
            db.items.where(id="198").delete()
            db.items.add(id=f"9{item.id}", v=0)  # new ones are not gone through
        item.v += 1

    assert add_up(db.items.all().sort("id")) == 199
    before = sum(range(200))
    # 1 more for each record that came before, 1000 for each earlier call.
    assert sums == [before] + [before + n * 50 + n * 1000 - 198 for n in (1, 2, 3)]
    assert db.items.get("199").v == 199 + 4 * 1000 + 1
    assert db.items.count() == 199 + 4


def test_a_function_finds_what_it_has_changed(db: senorita.Database) -> None:
    """By the key, and by a value that an index has."""
    db.items.add([{"id": n, "v": n} for n in range(20)])
    db.items.create_index("v")
    assert db.items.find_one({"v": 3}) == {"id": 3, "v": 3}

    @db.items.update
    def move(item: Any) -> None:
        if item.id > 0:
            before = {"id": item.id - 1, "v": item.id + 99}
            assert db.items.get(item.id - 1) == before
            assert db.items.find_one({"v": item.id + 99}) == before
            assert db.items.find_one({"v": item.id - 1}) is None
        item.v += 100

    assert move(db.items.all().sort("id")) == 20


@pytest.mark.parametrize("size", [10, 20_000])
def test_many_records(db: senorita.Database, size: int) -> None:
    text = "x" * size
    db.items.add([{"id": f"{n:04}", "v": n, "text": text} for n in range(300)])
    db.items.create_index("v", unique=True)
    db.items.create_index("w")

    @db.items.update
    def negate(item: Any) -> None:
        item.v = -item.v
        item.w = item.v % 7

    before = commits(db)
    assert negate(t"v >= 100") == 200
    assert commits(db) == before + 1
    assert db.items.sum("v") == sum(range(100)) - sum(range(100, 300))
    assert db.items.where(t"w == 3").count() == sum(-n % 7 == 3 for n in range(100, 300))

    @db.items.update
    def collide(item: Any) -> None:
        item.v = 1 if item.id == "0250" else item.v - 1

    with pytest.raises(DuplicateKeyError):
        collide(t"v < 0")
    assert db.items.where(t"v == -100").count() == 1  # all of it was undone


records = st.lists(
    st.fixed_dictionaries(
        {"v": st.integers(0, 9)},
        optional={"tags": st.lists(st.sampled_from("abc"), max_size=3), "w": st.integers(0, 3)},
    ),
    max_size=12,
)


@given(records, st.integers(0, 9), st.integers(0, 3), st.booleans())
def test_the_same_as_update(rows: list[dict[str, Any]], limit: int, by: int, index: bool) -> None:
    """A function does what update() does with the same change."""
    made = []
    for with_function in (False, True):
        db = senorita.open(":memory:")
        db.items.add([{"id": f"{n:02}", **row} for n, row in enumerate(rows)])
        if index and rows:
            db.items.create_index("v")
            db.items.create_index("tags")
        found = db.items.where(t"v <= {limit}").sort("-v").limit(5)
        if with_function:

            @db.items.update
            def change(item: Any, by: int) -> None:
                item.v += by
                item.setdefault("tags", []).append("z")
                item.pop("w", None)

            count = change(found, by)
        else:
            count = found.update(t"v += {by}; tags.append('z'); del w")
        assert db.cluster.check(deep=True)["ok"]
        made.append((count, list(db.items)))
    assert made[0] == made[1]


def test_records_that_expired(db: senorita.Database) -> None:
    db.sessions.create_index("seen", expire_after="1h")
    now = dt.datetime.now(dt.UTC)
    db.sessions.insert_many(
        [{"_id": "old", "seen": now - dt.timedelta(hours=2)}, {"_id": "new", "seen": now}]
    )

    @db.sessions.update
    def touch(session: Any) -> str:
        session.seen = dt.datetime.now(dt.UTC)
        return "touched"

    assert touch("new") == "touched"
    assert touch(db.sessions.all()) == 1
    with pytest.raises(NotFound):
        touch("old")


def test_functions_call_each_other(db: senorita.Database) -> None:
    @db.products.update
    def sell(product: Any, pieces: int) -> None:
        if product.stock < pieces:
            raise ValueError(product.name)
        product.stock -= pieces
        pay(product.price * pieces)

    @db.accounts.update
    def book(account: Any, amount: float) -> None:
        account.balance += amount

    def pay(amount: float) -> None:
        book("Asha", -amount)
        book("Ravi", amount)

    @db.products.update
    def sell_a_set(product: Any, *others: str) -> None:
        product.sets = product.get("sets", 0) + 1
        for name in others:
            sell(name, 1)

    sell_a_set("Desk lamp", "Office chair", "Poster")
    assert db.products.get("Desk lamp").sets == 1
    assert db.products.sum("stock") == 53
    assert [a.balance for a in db.accounts.sort("name")] == [500 - 132.5, 100 + 132.5]
    with pytest.raises(ValueError, match="Mug"):
        sell_a_set("Desk lamp", "Office chair", "Mug")
    assert db.products.get("Desk lamp").sets == 1
    assert db.products.sum("stock") == 53
    with pytest.raises(InvalidOperation, match="One would overwrite the other"):
        sell_a_set("Desk lamp", "Desk lamp")


def test_a_function_goes_on_after_another_one(db: senorita.Database) -> None:
    """What it has changed is stored before the other one begins, and stays if that
    one fails. What it changes afterwards is found, too."""
    db.items.add([{"id": n, "v": 0} for n in range(8)])
    seen = []

    @db.items.update
    def more(item: Any, much: int) -> Any:
        item.v += much
        return item.v

    @db.transaction
    def fail() -> None:
        db.notes.add(id=1)
        raise KeyError("no")

    @db.items.update
    def go_through(item: Any) -> None:
        item.v += 1
        if item.id == 2:
            seen.append(more(1, 10))
        elif item.id == 4:
            with pytest.raises(KeyError):
                fail()
        elif item.id in (3, 5, 7):
            seen.append(db.items.sum("v"))

    assert go_through(db.items.all()) == 8
    assert seen == [11, 13, 15, 17]
    assert [item.v for item in db.items.sort("id")] == [1, 11, 1, 1, 1, 1, 1, 1]
    assert db.notes.count() == 0


def test_a_conflict_repeats_the_whole_transaction(db: senorita.Database) -> None:
    """A part of it would read the same as before."""
    calls = []

    @db.transaction
    def inner() -> None:
        calls.append("inner")
        if len(calls) == 2:
            raise WriteConflict("as an operation of somebody else would cause")

    @db.transaction
    def outer() -> None:
        calls.append("outer")
        inner()

    outer()
    assert calls == ["outer", "inner"] * 2


def test_time_and_the_log_of_slow_operations(
    db: senorita.Database, caplog: pytest.LogCaptureFixture
) -> None:
    config = senorita.Config(query_timeout=0.5, slow_query_threshold=0.4)
    with senorita.open(":memory:", config=config) as other:
        other.items.add([{"n": n} for n in range(4)])

        @other.items.update
        def slowly(item: Any) -> None:
            time.sleep(0.15)  # the function's own time does not count
            item.n += 1

        before = other.cluster.metrics()["operations"]["update"]["count"]
        with caplog.at_level(logging.WARNING, "senorita"):
            assert slowly(t"n >= 0") == 4
        assert caplog.records == []
        assert other.cluster.metrics()["operations"]["update"]["count"] == before + 1

    config = senorita.Config(slow_query_threshold=1e-9)
    with senorita.open(":memory:", config=config) as other:
        other.items.add(id="a", n=1)

        @other.items.update
        def quickly(item: Any) -> None:
            item.n += 1

        with caplog.at_level(logging.WARNING, "senorita"):
            quickly("a")
            quickly(t"n < {5}")
            quickly(other.items.get("a"))
        facts = [record.senorita for record in caplog.records]  # type: ignore[attr-defined]
        slow = [fact for fact in facts if fact.get("operation") == "update"]
        assert [fact["function"] for fact in slow] == ["quickly"] * 3
        assert [fact["collection"] for fact in slow] == ["main.items"] * 3
        assert slow[0]["filter"] == slow[2]["filter"]  # the key, not the whole record
        assert "'a'" not in str(facts)


def test_errors_of_the_function_are_not_errors_of_the_database(db: senorita.Database) -> None:
    @db.products.update
    def fails(product: Any, error: Exception) -> None:
        product.price = 1
        raise error

    with pytest.raises(KeyError):
        fails("Mug", KeyError("x"))
    assert db.cluster.metrics()["operations"]["update"]["errors"] == 0
    with pytest.raises(NotFound):
        fails("Nothing", KeyError("x"))
    assert db.cluster.metrics()["operations"]["update"]["errors"] == 1
    assert db.products.get("Mug").price == 8


# --- @db.<collection>.rule ----------------------------------------------------------------


def test_a_rule_holds_for_every_way_to_store(db: senorita.Database) -> None:
    asked: list[Any] = []

    @db.products.rule
    def stock_must_not_be_negative(product: Any) -> bool:
        assert type(product) is Record
        asked.append(product.name)
        return bool(product.stock >= 0)

    bad = {"name": "Bad", "stock": -1}
    products = db.products

    @products.update
    def sell(product: Any, pieces: int) -> None:
        product.stock -= pieces

    ways: list[Callable[[], Any]] = [
        lambda: products.add(bad),
        lambda: products.add([{"name": "Good", "stock": 1}, bad]),
        lambda: products.insert_one(bad),
        lambda: products.insert_many([{"name": "Good", "stock": 1}, bad]),
        lambda: products.where(name="Mug").update(stock=-1),
        lambda: products.all().update(t"stock -= 1"),
        lambda: products.update_one({"name": "Mug"}, {"$inc": {"stock": -1}}),
        lambda: products.update_many({}, {"$inc": {"stock": -1}}),
        lambda: products.update_one({"name": "Bad"}, {"$set": {"stock": -1}}, upsert=True),
        lambda: products.replace_one({"name": "Mug"}, {"stock": -5}),
        lambda: products.replace_one({"name": "Bad"}, {"stock": -5}, upsert=True),
        lambda: products.find_one_and_update({"name": "Mug"}, {"$set": {"stock": -1}}),
        lambda: products.find_one_and_replace({"name": "Mug"}, {"stock": -1}),
        lambda: products.import_ndjson(io.StringIO('{"name": "Bad", "stock": -1}\n')),
        lambda: sell("Mug", 1),
        lambda: sell(products.all(), 1),
        lambda: db.cluster["main"]["products"].insert_one(bad),
        lambda: db.cluster.run_transaction(lambda txn: txn["main"].products.add(bad)),
        lambda: db.transaction(lambda: products.add(bad))(),
    ]
    before = list(products)
    for way in ways:
        with pytest.raises(ValidationError, match=r"(?m)^products: stock must not be negative$"):
            way()
        assert list(products) == before
    with pytest.raises(ValidationError) as caught:
        products.add(name="Bad")
    assert str(caught.value) == (
        "products: stock must not be negative (this record has no field 'stock')"
    )
    asked.clear()
    products.where(name="Desk lamp").update(stock=1)
    products.where(name="Desk lamp").update(stock=1)  # it does not change: nothing is stored
    products.where(name="Desk lamp").delete()
    assert asked == ["Desk lamp"]
    db.cluster["other"].products.add(bad)  # another collection
    db.other.add(bad)


def test_what_a_rule_can_answer(db: senorita.Database) -> None:
    answers: dict[str, Any] = {
        "true": True,
        "none": None,
        "one": 1,
        "text": "yes",
        "found": db.products.where(name="Mug"),
        "false": False,
        "zero": 0,
        "empty": "",
        "nothing": [],
        "error": KeyError("mine"),
        "attribute": AttributeError("mine"),
    }

    @db.items.rule
    def _it_is_right_(item: Any) -> Any:
        answer = answers[item.id]
        if isinstance(answer, Exception):
            raise answer
        return answer

    for name in ("true", "none", "one", "text", "found"):
        db.items.add(id=name)
    for name in ("false", "zero", "empty", "nothing"):
        with pytest.raises(ValidationError, match=r"^items: it is right$"):
            db.items.add(id=name)
    for name in ("error", "attribute"):
        with pytest.raises(type(answers[name]), match="mine"):
            db.items.add(id=name)
    assert db.items.count() == 5


@pytest.mark.sync_only  # those for asyncio are in test_async_functions.py
def test_a_rule_can_read_but_not_change(db: senorita.Database) -> None:
    @db.orders.rule
    def the_product_must_exist(order: Any) -> bool:
        return db.products.get(order.product) is not None

    @db.transaction
    def new(name: str) -> None:
        db.products.add(name=name)
        db.orders.add(product=name)

    db.orders.add(product="Mug")
    with pytest.raises(ValidationError, match="orders: the product must exist"):
        db.orders.add(product="Pen")
    new("Pen")  # it sees what the transaction has done
    with db.cluster.transaction() as txn:
        txn["main"].products.add(name="Ink")
        txn["main"].orders.add(product="Ink")
        with pytest.raises(ValidationError):
            txn["main"].orders.add(product="Nothing")
    assert db.orders.count() == 3

    actions: list[Callable[[], Any]] = [lambda: db.counters.add(n=1)]

    @db.notes.rule
    def acts(note: Any) -> None:
        actions[0]()

    for function in (
        lambda: db.notes.add(text="x"),
        db.transaction(lambda: db.notes.add(text="x")),
        lambda: db.cluster.run_transaction(lambda txn: txn["main"].notes.add(text="x")),
    ):
        with pytest.raises(InvalidOperation, match="a rule only looks at a record"):
            function()
    actions[0] = db.transaction(lambda: None)
    with pytest.raises(InvalidOperation, match="a rule only looks at a record"):
        db.notes.add(text="x")
    assert db.notes.count() == db.counters.count() == 0

    @db.items.rule
    def changes_it(item: Any) -> None:
        item.v = 5

    with pytest.raises(AttributeError, match="this is a copy"):
        db.items.add(v=1)


def test_rules_that_are_defined_again(db: senorita.Database) -> None:
    def define(source: str) -> Any:
        scope: dict[str, Any] = {"db": db}
        exec(source, scope)  # as at a prompt, or a cell of a notebook
        return scope["check"]

    template = "@db.items.rule\ndef check(item):\n    return item.v < {}\n"
    first = define(template.format(5))
    assert callable(first)
    db.items.add(v=4)
    define(template.format(3))  # in place of the first one
    with pytest.raises(ValidationError, match="items: check"):
        db.items.add(v=4)
    db.items.add(v=2)

    def not_more_than(limit: int) -> None:
        @db.items.rule
        def there_is_a_limit(item: Any) -> bool:
            return bool(item.v <= limit)

    not_more_than(1)
    not_more_than(100)  # a rule of its own
    with pytest.raises(ValidationError, match="there is a limit"):
        db.items.add(v=2)
    db.items.add(v=1)
    with pytest.raises(ValidationError, match="a rule needs a name"):
        db.items.rule(lambda item: True)


def test_decorating_does_not_open_the_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "senorita.toml").write_text(
        "[collections.products]\nkey = 'name'\n[security]\nencryption = 'none'\n", encoding="utf-8"
    )
    db = MainDatabase()

    @db.products.rule
    def stock_must_not_be_negative(product: Any) -> bool:
        return bool(product.stock >= 0)

    @db.products.update
    def sell(product: Any, pieces: int) -> None:
        product.stock -= pieces

    @db.transaction
    def add(name: str) -> None:
        db.products.add(name=name, stock=5)

    assert not (tmp_path / "data").exists()
    try:
        add("Mug")
        sell("Mug", 2)
        for _ in range(2):
            with pytest.raises(ValidationError, match="stock must not be negative"):
                sell("Mug", 9)
            db.close()  # the rules and functions are the program's, and stay
        assert db.products.get("Mug").stock == 3
    finally:
        db.close()


# --- all at once --------------------------------------------------------------------------


def test_money_moves_and_never_disappears(tmp_path: Path) -> None:
    with senorita.open(tmp_path / "data", config=DISK_CONFIG) as db:
        db.create_collection("accounts", key="name")
        names = "abcdef"
        db.accounts.add([{"name": name, "balance": 100} for name in names])

        @db.accounts.rule
        def nobody_can_owe(account: Any) -> bool:
            return bool(account.balance >= 0)

        @db.accounts.update
        def pay(account: Any, receiver: str, amount: int) -> None:
            account.balance -= amount
            receive(receiver, amount)

        @db.accounts.update
        def receive(account: Any, amount: int) -> None:
            account.balance += amount

        @db.transaction
        def audit() -> int:
            return int(db.accounts.sum("balance"))

        @db.accounts.update
        def tax_and_return(account: Any) -> None:
            account.balance += 0
            account.audited = account.get("audited", 0) + 1

        def work(seed: int) -> int:
            rng = random.Random(seed)
            refused = 0
            for _ in range(25):
                payer, receiver = rng.sample(names, 2)
                try:
                    pay(payer, receiver, rng.randint(1, 60))
                except ValidationError:  # nobody can owe
                    refused += 1
                assert audit() == 600
                if rng.random() < 0.1:
                    assert tax_and_return(db.accounts.all()) == 6
            return refused

        with ThreadPoolExecutor(6) as pool:
            assert sum(pool.map(work, range(6))) > 0
        assert audit() == 600
        assert db.accounts.min("balance") >= 0
