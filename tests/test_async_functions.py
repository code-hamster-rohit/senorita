"""Functions that change the database, as ``async def``, and ``senorita.asyncio`` (M7
design, step 7b). ``tests/test_functions.py`` runs through the async API as well; here
is what only ``asyncio`` has: tasks, cancellation, and an event loop to keep going."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import inspect
import logging
import pickle
import random
import threading
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterator
from pathlib import Path
from typing import Any

import pytest

import senorita
import senorita.asyncio
from senorita import InvalidOperation, NotFound, Record, ValidationError, WriteConflict
from senorita._client import _async_functions as functions
from senorita._client import _functions, _runner
from senorita._client._functions import running
from senorita._client.main import AsyncMainDatabase, MainDatabase

from ._async_bridge import gather_gradually, run_in_debug_loop, start_gradually
from .conftest import DISK_CONFIG

Opener = Callable[..., Any]

SETUP = """
[collections.products]
key = "name"
index = ["price"]

[security]
encryption = "none"
"""


@pytest.fixture(params=["memory", "btree"])
def shop(request: pytest.FixtureRequest, tmp_path: Path) -> Opener:
    """``async with shop() as db``: some products, by their name."""

    @contextlib.asynccontextmanager
    async def opened(**settings: Any) -> Any:
        folder: Any = ":memory:" if request.param == "memory" else tmp_path / "data"
        config = DISK_CONFIG.with_overrides(**settings)
        async with senorita.asyncio.open(folder, config=config) as db:
            await db.create_collection("products", key="name")
            await db.products.add(
                [
                    {"name": "Lamp", "price": 35, "stock": 12},
                    {"name": "Mug", "price": 8, "stock": 100},
                ]
            )
            yield db
            assert (await db.cluster.check(deep=True))["ok"]

    return opened


# --- functions ------------------------------------------------------------------------------


async def test_async_and_plain_functions(shop: Opener) -> None:
    async with shop() as db:

        @db.products.update
        async def sell(product: Any, pieces: int, *, fails: bool = False) -> Any:
            """Sell some."""
            product.stock -= pieces
            await db.orders.add(product=product.name, pieces=pieces)
            assert await db.orders.count() > 0
            if fails:
                raise KeyError(product.name)
            return product

        @db.products.update
        def discount(product: Any, percent: int) -> float:
            product.price = product.price * (100 - percent) / 100
            return float(product.price)

        @db.transaction
        async def close(name: str) -> int:
            left = await sell(name, 1)
            await discount(name, 50)
            return int(left.stock)

        lamp = await sell("Lamp", 2)
        assert type(lamp) is Record
        assert lamp == await db.products.get("Lamp") == {"name": "Lamp", "price": 35, "stock": 10}
        with pytest.raises(KeyError):
            await sell("Lamp", 2, fails=True)
        with pytest.raises(NotFound):
            await sell("Desk", 2)
        with pytest.raises(NotFound):
            await discount("Desk", 2)
        assert await db.orders.count() == 1
        assert await sell(product="Mug", pieces=1) == {"name": "Mug", "price": 8, "stock": 99}
        assert await sell(t"price < 100", 1) == 2
        assert await sell(db.products.where(t"price < 10").limit(1), 1) == 1
        assert await sell(await db.products.get("Mug"), 1)
        assert await discount(db.products.all(), 10) == 2
        assert await discount(product="Lamp", percent=0) == 31.5
        assert await close("Lamp") == 8
        assert (await db.products.get("Lamp")).price == 15.75
        for wrong in (db.products, db.orders.all()):
            for function in (sell, discount):
                with pytest.raises(ValidationError, match=r"every record of|got a selection of"):
                    await function(wrong, 1)
        with pytest.raises(ValidationError, match=r"sell\(\) needs a record first"):
            await sell()
        # What a web framework looks at.
        assert (sell.__name__, sell.__doc__) == ("sell", "Sell some.")
        assert list(inspect.signature(sell).parameters) == ["product", "pieces", "fails"]
        assert all(map(inspect.iscoroutinefunction, (sell, discount, close)))


async def test_each_task_has_a_transaction_of_its_own(shop: Opener) -> None:
    async with shop() as db:
        half, go_on = asyncio.Event(), asyncio.Event()

        @db.transaction
        async def slow() -> int:
            await db.products.where(name="Lamp").update(stock=1)
            half.set()
            await go_on.wait()
            return int((await db.products.get("Lamp")).stock)

        @db.products.update
        async def quick(product: Any) -> int:
            product.stock += 1
            return int((await db.products.get("Lamp")).stock)

        task = asyncio.create_task(slow())
        await half.wait()
        assert (await db.products.get("Lamp")).stock == 12  # not stored yet
        assert await quick("Mug") == 12
        go_on.set()
        assert await task == 1
        assert await db.products.sum("stock") == 102


async def test_a_function_runs_again_after_a_conflict(shop: Opener) -> None:
    async with shop() as db:
        runs = []

        @db.products.update
        async def sell(product: Any) -> int:
            runs.append(product.stock)
            await db.orders.add(product=product.name)
            product.stock -= 1
            if len(runs) < 6:  # by now it runs alone, for a while

                async def interfere() -> None:
                    await db.products.where(name="Lamp").update(t"stock += 10")

                await start_outside(interfere())
            return len(runs)

        outside = asyncio.Queue[tuple[Any, asyncio.Event]]()

        async def start_outside(work: Any) -> None:
            """As another request of a web server would."""
            done = asyncio.Event()
            outside.put_nowait((work, done))
            await done.wait()

        async def others() -> None:
            while True:
                work, done = await outside.get()
                await work
                done.set()

        async with asyncio.TaskGroup() as group:
            helper = group.create_task(others())
            functions_alone, functions.FUNCTION_ALONE = functions.FUNCTION_ALONE, 0.05
            try:
                assert await sell("Lamp") == 6
            finally:
                functions.FUNCTION_ALONE = functions_alone
                helper.cancel()
        assert runs == [12, 22, 32, 42, 52, 62]
        assert (await db.products.get("Lamp")).stock == 61
        assert await db.orders.count() == 1


async def test_tasks_that_a_function_starts(shop: Opener) -> None:
    async with shop() as db:

        async def take(name: str) -> int:
            return int(await db.products.where(name=name).update(t"stock -= 1"))

        async def wait_and_take(name: str, over: asyncio.Event) -> int:
            await over.wait()
            return await take(name)

        message = "this task was started in 'work', which is a transaction and still runs"
        over = asyncio.Event()
        tasks: list[asyncio.Task[int]] = []

        @db.transaction
        async def work(how: Callable[[], Awaitable[Any]]) -> Any:
            await take("Lamp")
            return await how()

        async def in_a_group() -> None:
            async with asyncio.TaskGroup() as group:
                group.create_task(take("Mug"))

        with pytest.raises(InvalidOperation, match=message):
            await work(lambda: asyncio.gather(take("Mug"), take("Lamp")))
        with pytest.RaisesGroup(pytest.RaisesExc(InvalidOperation, match=message)):
            await work(in_a_group)
        with pytest.raises(InvalidOperation, match=message):
            await work(lambda: asyncio.create_task(work(lambda: take("Mug"))))
        assert await db.products.sum("stock") == 112

        async def start_one() -> None:
            tasks.append(asyncio.create_task(wait_and_take("Mug", over)))

        await work(start_one)
        assert await db.products.sum("stock") == 111
        over.set()
        assert await tasks[0] == 1  # the function has returned, so this is one of its own
        assert await db.products.sum("stock") == 110
        # These run it in the same task.
        assert await work(lambda: asyncio.wait_for(take("Mug"), 5)) == 1

        async def with_a_limit() -> int:
            async with asyncio.timeout(5):
                return await take("Mug")

        assert await work(with_a_limit) == 1
        assert await db.products.sum("stock") == 106


@pytest.mark.parametrize("what", ["update", "add", "function", "count", "loop", "migrate"])
async def test_a_refused_call_whose_thread_comes_late(
    shop: Opener, monkeypatch: pytest.MonkeyPatch, what: str
) -> None:
    """A function is undone because a task that it has started was refused, while the call
    of another one still waits for its thread. That one is refused, too: it must not
    happen on its own then."""
    over = threading.Event()
    tasks: list[asyncio.Future[Any]] = []
    real = _functions.on_behalf

    def late(owner: Any, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        if tasks and owner[1] is tasks[-1]:
            assert over.wait(10)
        return real(owner, fn, *args, **kwargs)

    monkeypatch.setattr(_functions, "on_behalf", late)
    async with shop() as db:

        @db.products.update
        def sell(product: Any) -> None:
            product.stock -= 1

        async def names() -> list[str]:
            return [product.name async for product in db.products]

        def empty(old: Any) -> None:
            old.products.all().delete()

        calls: dict[str, Callable[[], Coroutine[Any, Any, Any]]] = {
            "update": lambda: db.products.where(name="Lamp").update(stock=0),
            "add": lambda: db.products.add(name="Vase", price=20, stock=1),
            "function": lambda: sell("Lamp"),
            "count": db.products.count,
            "loop": names,
            "migrate": lambda: db.migrate([senorita.Migration(1, "nothing left", empty)]),
        }

        @db.transaction
        async def work() -> None:
            tasks.extend(asyncio.ensure_future(calls[what]()) for _ in range(2))
            await asyncio.gather(*tasks)

        message = "this task was started in 'work', which is a transaction and still runs"
        with pytest.raises(InvalidOperation, match=message):
            await work()
        assert not tasks[1].done()
        over.set()
        with pytest.raises(InvalidOperation, match=message):
            await tasks[1]
        stock = {product.name: product.stock async for product in db.products}
        assert stock == {"Lamp": 12, "Mug": 100}
        assert await db.migrations() == []


async def test_a_function_that_is_cancelled(shop: Opener) -> None:
    async with shop() as db:
        reached = asyncio.Event()

        @db.transaction
        async def slow() -> None:
            await db.products.where(name="Lamp").update(stock=0)
            await db.notes.add(text="x")
            reached.set()
            await asyncio.sleep(60)

        task = asyncio.create_task(slow())
        await reached.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await slow()
        assert (await db.products.get("Lamp")).stock == 12  # and this task goes on as before
        assert await db.notes.count() == 0
        await db.notes.add(text="y")
        assert await db.notes.count() == 1


async def test_a_part_that_is_cancelled(shop: Opener) -> None:
    async with shop() as db:

        @db.transaction
        async def part() -> None:
            await db.notes.add(text="x")
            await asyncio.sleep(60)

        @db.transaction
        async def whole() -> None:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.1):
                    await part()
            await db.notes.add(text="y")

        await whole()
        assert [note.text async for note in db.notes.all()] == ["y"]
        assert running.get() is None  # and this task is in no function any more


async def test_functions_that_run_alone(shop: Opener, monkeypatch: pytest.MonkeyPatch) -> None:
    alive: list[_runner.Runner] = []
    most = 0

    class Counted(_runner.Runner):
        def __init__(self) -> None:
            nonlocal most
            alive.append(self)
            most = max(most, len(alive))
            super().__init__()

        def shutdown(self) -> None:
            alive.remove(self)
            super().shutdown()

    monkeypatch.setattr(functions, "Runner", Counted)
    async with shop() as db:
        runner, cluster = db._runner, db.cluster.sync

        async def once() -> int:
            await db.notes.add(text="x")
            return 1

        def alone() -> Awaitable[int]:
            return functions._alone(runner, cluster, once)

        # One after another, each with a thread that ends with it.
        assert await gather_gradually([alone() for _ in range(10)]) == [1] * 10
        assert most == 1 and alive == []
        # One in another is alone already.
        async with asyncio.timeout(20):
            assert await functions._alone(runner, cluster, alone) == 1
        assert most == 1


async def test_cancelled_at_any_moment(shop: Opener) -> None:
    """All of it is stored, or nothing, whenever the cancellation comes."""
    async with shop() as db:

        @db.products.update
        async def sell(product: Any) -> None:
            product.stock -= 1
            await db.orders.add(product=product.name)

        done = 0
        for n in range(120):
            task = asyncio.create_task(sell("Mug"))
            for _ in range(n % 12):
                await asyncio.sleep(0)
            if n % 3:
                await asyncio.sleep(n / 40_000)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
                done += 1
            orders = await db.orders.count()
            assert (await db.products.get("Mug")).stock == 100 - orders
        assert orders >= done


async def test_many_at_the_same_record(shop: Opener) -> None:
    async with shop() as db:

        @db.products.update
        async def sell(product: Any, pieces: int) -> None:
            product.stock -= pieces
            await db.orders.add(product=product.name, pieces=pieces)

        @db.products.update
        def plain(product: Any) -> None:
            product.stock -= 1

        @db.transaction
        async def sell_two() -> None:
            await db.products.where(name="Mug").update(t"stock -= 2")
            await db.orders.add(product="Mug", pieces=2)

        async def by_hand(txn: senorita.AsyncTransaction) -> None:
            await txn["main"].products.where(name="Mug").update(t"stock -= 3")
            await txn["main"].orders.add(product="Mug", pieces=3)

        calls = [
            call
            for _ in range(25)
            for call in (
                sell("Mug", 1),
                sell_two(),
                plain("Mug"),
                db.cluster.run_transaction(by_hand),
                db.notes.add(text="something else"),
            )
        ]
        await gather_gradually(calls)
        assert (await db.products.get("Mug")).stock == 100 - 25 * (1 + 2 + 1 + 3)
        assert await db.orders.sum("pieces") == 25 * (1 + 2 + 3)
        assert await db.notes.count() == 25


async def test_one_that_runs_alone_needs_no_free_thread(
    shop: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The threads of the cluster may all be waiting for it to end."""
    monkeypatch.setattr(_runner, "_threads", lambda: 2)
    monkeypatch.setattr(functions, "FUNCTION_ALONE", 60.0)  # nobody ends it but itself
    monkeypatch.setattr(functions, "OPTIMISTIC_ATTEMPTS", 0)
    async with shop() as db:
        conflicts = 0

        @db.products.update
        async def sell(product: Any) -> None:
            nonlocal conflicts
            if not conflicts:
                conflicts += 1
                raise WriteConflict("as if")
            for _ in range(5):  # everybody waits for this one meanwhile
                await asyncio.sleep(0.01)
                await db.orders.add(product=product.name)
            product.stock -= 1

        began = time.monotonic()
        others = await start_gradually(db.notes.add(n=n) for n in range(100))
        sold = asyncio.create_task(sell("Mug"))
        others += await start_gradually(db.notes.add(n=n) for n in range(100))
        await asyncio.gather(sold, *others)
        await asyncio.gather(*(db.notes.add(n=n) for n in range(20)))
        assert time.monotonic() - began < 30
        assert await db.notes.count() == 220
        assert await db.orders.count() == 5


async def test_cursors_in_a_function(shop: Opener) -> None:
    async with shop() as db:
        await db.items.add([{"id": f"{n:03}", "n": n} for n in range(400)])
        outside = aiter(db.items.sort("id"))
        assert (await anext(outside)).n == 0
        kept: list[Any] = []

        @db.transaction
        async def work() -> int:
            total = 0
            async for item in db.items.sort("id"):
                if item.n % 100 == 0:
                    # Not seen by the cursor, which reads one moment.
                    await db.items.where(id="399").update(t"n += 1000")
                    await db.items.add(id=f"x{item.n}", n=0)
                total += item.n
            async for item in db.items.find(sort="_id"):  # as it is by now
                if item["n"] > 4000:
                    kept.append(item["_id"] if "_id" in item else item["id"])
                    break
            found = aiter(db.items.all())
            await anext(found)
            assert found._ahead is None  # type: ignore[attr-defined]  # one thing at a time
            kept.append(found)
            assert len(await db.items.find().to_list(100)) == 100
            assert len(await db.items.aggregate([{"$match": {}}]).to_list()) == 404
            return total

        assert await work() == sum(range(400))
        assert kept[0] == "399"
        with pytest.raises(InvalidOperation, match="the transaction is over"):
            async for _ in kept[1]:
                pass
        # One that began before, and outside, does not take part.
        assert sum([item.n async for item in outside]) == sum(range(400))
        assert await db.items.count() == 404


async def test_a_handle_of_a_transaction_begun_by_hand(shop: Opener) -> None:
    async with shop() as db:

        async def raise_all(database: senorita.AsyncDatabase) -> int:
            @database.products.update
            async def more(product: Any, by: int) -> None:
                product.price += by
                await database.notes.add(text=product.name)
                if by < 0:
                    raise KeyError

            @database.transaction
            async def twice() -> None:
                await more("Lamp", 5)
                with pytest.raises(KeyError):
                    await more("Mug", -5)

            await twice()
            return int(await more(database.products.all(), 1))

        async with db.cluster.transaction() as txn:
            assert await raise_all(txn["main"]) == 2
            assert await db.products.sum("price") == 43
            assert await txn["main"].products.sum("price") == 50
        assert await db.products.sum("price") == 50
        assert await db.notes.count() == 3
        await db.migrate([senorita.Migration(1, "prices", raise_all, transaction=True)])
        assert await db.products.sum("price") == 57

        @db.transaction
        async def migrate() -> None:
            await db.migrate([])

        with pytest.raises(InvalidOperation, match="migrations cannot run inside a transaction"):
            await migrate()


async def test_what_can_stand_below_the_line(shop: Opener) -> None:
    async with shop() as db:
        products = db.products

        async def generator() -> Any:
            yield 1

        def uses_db(product: Any) -> None:
            db.orders.add(product=product.name)

        def uses_a_collection(product: Any) -> bool:
            return len([products.get(name) for name in product.others]) > 0

        def plain(product: Any) -> None:
            product.db = 1  # a field that happens to have this name

        for line in (db.transaction, products.update, products.rule):
            for wrong, message in (
                (generator, "'generator' is a generator"),
                (int, "stands in the line above a function"),
                (uses_db, "'uses_db' .*has to be an async def, and to await what it does with"),
                (uses_a_collection, "'uses_a_collection' .*has to be an async def"),
            ):
                with pytest.raises(ValidationError, match=message):
                    line(wrong)
        with pytest.raises(ValidationError, match="'plain' has to be an async def"):
            db.transaction(plain)
        products.update(plain)
        with pytest.raises(ValidationError, match="this would change every record of products"):
            products.update(price=5)
        with pytest.raises(ValidationError, match=r"@db.products.rule stands in the line above"):
            products.rule()


async def test_rules(shop: Opener) -> None:
    async with shop() as db:

        @db.products.rule
        def stock_must_not_be_negative(product: Any) -> bool:
            return bool(product.stock >= 0)

        @db.orders.rule
        async def the_product_must_exist(order: Any) -> bool:
            names = [product.name async for product in db.products.all()]
            assert await db.products.where(name=order.product).first() == (
                await db.products.get(order.product)
            )
            return order.product in names

        @db.transaction
        async def new(name: str) -> None:
            await db.products.add(name=name, stock=1)
            await db.orders.add(product=name)

        await db.orders.add(product="Mug")
        with pytest.raises(ValidationError, match=r"^orders: the product must exist$"):
            await db.orders.add(product="Pen")
        await new("Pen")  # the rule sees what the transaction has done
        with pytest.raises(ValidationError, match=r"^products: stock must not be negative$"):
            await db.products.all().update(t"stock -= 50")
        with pytest.raises(ValidationError, match=r"\(this record has no field 'stock'\)"):
            await db.products.add(name="Ink")
        async with db.cluster.transaction() as txn:
            with pytest.raises(ValidationError, match="the product must exist"):
                await txn["main"].orders.insert_one({"product": "Ink"})
        assert await db.orders.count() == 2

        async def with_a_limit() -> None:
            async with asyncio.timeout(1):
                await db.products.get("Mug")

        # Also of more records than are fetched at once.
        @db.items.rule
        async def many_can_be_read(item: Any) -> bool:
            return len([1 async for _ in db.many.all()]) == 300

        await db.many.add([{"id": f"{n}"} for n in range(300)])
        await db.items.add(v=0)

        @db.broken.rule
        async def it_is_broken(record: Any) -> None:
            raise RuntimeError("a mistake in the rule")

        with pytest.raises(RuntimeError, match="a mistake in the rule"):
            await db.broken.add(v=0)

        def define() -> None:
            @db.later.rule
            def uses_what_comes_later(record: Any) -> bool:
                return helper(record)

            def helper(record: Any) -> bool:
                return record.v > 0  # type: ignore[no-any-return]

        define()
        await db.later.add(v=1)
        with pytest.raises(ValidationError, match="uses db, so it has to be an async def"):

            @db.later.rule
            def awaits_nothing(record: Any) -> bool:
                return all(map(lambda name: db.products.get(name), record.names))

        waits: list[Callable[[], Awaitable[Any]]] = [
            lambda: asyncio.sleep(0.01),
            lambda: asyncio.sleep(0),
            with_a_limit,
        ]

        @db.notes.rule
        async def it_waits(note: Any) -> None:
            await waits[note.n]()

        for n in range(len(waits)):
            with pytest.raises(InvalidOperation, match="It can await the database, but nothing"):
                await db.notes.add(n=n)
        waits[0] = lambda: db.items.add(v=1)
        with pytest.raises(InvalidOperation, match="a rule only looks at a record"):
            await db.notes.add(n=0)
        waits[0] = lambda: new("x")
        with pytest.raises(InvalidOperation, match="a rule only looks at a record"):
            await db.notes.add(n=0)

        scope = {"db": db}
        for limit in (3, 5):  # as at a prompt: the second takes the place of the first
            exec(f"@db.items.rule\nasync def check(item):\n    return item.v < {limit}", scope)
        await db.items.add(v=4)
        with pytest.raises(ValidationError, match="items: check"):
            await db.items.add(v=5)


async def test_time_and_the_log(shop: Opener, caplog: pytest.LogCaptureFixture) -> None:
    async with shop(query_timeout=0.3, slow_query_threshold=0.25) as db:

        @db.products.update
        async def slowly(product: Any) -> None:
            await asyncio.sleep(0.2)  # it does not count
            product.stock += 1

        before = (await db.cluster.metrics())["operations"]["update"]
        with caplog.at_level(logging.WARNING, "senorita"):
            assert await slowly(db.products.all()) == 2
        assert [r for r in caplog.records if "update" in r.getMessage()] == []
        after = (await db.cluster.metrics())["operations"]["update"]
        assert after["count"] == before["count"] + 1


async def test_money_moves_and_never_disappears(shop: Opener) -> None:
    async with shop() as db:
        await db.create_collection("accounts", key="name")
        names = "abcdef"
        await db.accounts.add([{"name": name, "balance": 100} for name in names])

        @db.accounts.rule
        async def nobody_can_owe(account: Any) -> bool:
            return bool(account.balance >= 0)

        @db.accounts.update
        async def pay(account: Any, receiver: str, amount: int) -> None:
            account.balance -= amount
            await asyncio.sleep(0)
            await receive(receiver, amount)

        @db.accounts.update
        def receive(account: Any, amount: int) -> None:
            account.balance += amount

        @db.transaction
        async def audit() -> int:
            return sum([account.balance async for account in db.accounts])

        async def work(seed: int) -> int:
            rng = random.Random(seed)
            refused = 0
            for _ in range(15):
                payer, receiver = rng.sample(names, 2)
                try:
                    await pay(payer, receiver, rng.randint(1, 60))
                except ValidationError:
                    refused += 1
                assert await audit() == 600
            return refused

        assert sum(await asyncio.gather(*map(work, range(8)))) > 0
        assert await db.accounts.min("balance") >= 0


# --- senorita.asyncio -------------------------------------------------------------------------


async def test_open(tmp_path: Path) -> None:
    folder = tmp_path / "new"
    async with senorita.asyncio.open(folder, encryption="none") as db:
        assert repr(db) == "<AsyncDatabase 'main'>"
        await db.products.add(id="a")
    with pytest.raises(InvalidOperation, match="closed"):
        await db.products.count()
    again = await senorita.asyncio.open(folder, create=False)
    assert await again.products.count() == 1
    await again.close()
    with pytest.raises(senorita.ConfigurationError, match="there is no database in"):
        await senorita.asyncio.open(tmp_path / "missing", create=False)


@pytest.fixture
def main(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """The database of a setup file, not open yet."""
    (tmp_path / "senorita.toml").write_text(SETUP, encoding="utf-8")
    monkeypatch.setenv("SENORITA_CONFIG", str(tmp_path / "senorita.toml"))
    database = MainDatabase()
    yield AsyncMainDatabase(database)
    database.close()


FIRST: dict[str, Callable[[Any], Awaitable[Any]]] = {
    "get": lambda db: db.products.get("Mug"),
    "add": lambda db: db.products.add(name="Mug", price=5),
    "loop": lambda db: _all(db.products.where(t"price < 5").sort("price")),
    "find": lambda db: db.products.find({"price": 5}).sort("price").skip(1).limit(3).to_list(),
    "find with a hint": lambda db: db.products.find(sort="price", hint="price_1").to_list(),
    "explain": lambda db: db.products.find().batch_size(5).explain(),
    "aggregate": lambda db: db.products.aggregate([{"$count": "n"}]).to_list(),
    "group": lambda db: db.products.group("price").count(),
    "a transaction": lambda db: db.transaction(_nothing)(),
    "a function": lambda db: db.products.update(_change)(t"price > 5"),
    "a plain function": lambda db: db.products.update(lambda product: None)(db.products.all()),
    "ready": lambda db: db.__aenter__(),
    "collections": lambda db: db.list_collections(),
}


async def _all(selection: Any) -> list[Any]:
    return [record async for record in selection]


async def _nothing() -> None:
    pass


async def _change(product: Any) -> None:
    product.price = 0


@pytest.mark.parametrize("first", FIRST)
def test_the_first_use_opens_it_in_a_thread(main: Any, tmp_path: Path, first: str) -> None:
    async def work() -> None:
        copy.copy(main.products.find({"price": 5}))
        assert not (tmp_path / "data").exists()
        await FIRST[first](main)
        assert (tmp_path / "data").exists()
        assert await main.products.list_indexes()

    run_in_debug_loop(work())  # which finds everything that the event loop does itself


def test_a_failure_to_close_it_ends_the_threads(main: Any, monkeypatch: Any) -> None:
    async def work() -> list[threading.Thread]:
        await main.products.add(name="Mug")
        engine = main._sync._cluster._engine
        real = engine.close

        def fails() -> None:
            real()
            raise senorita.StorageError("the disk is gone")

        monkeypatch.setattr(engine, "close", fails)
        threads = list(main._runner._threads)
        with pytest.raises(senorita.StorageError):
            await main.close()
        return threads

    threads = run_in_debug_loop(work())
    assert threads
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()

    async def again() -> None:
        assert await main.products.count() == 1  # the next use opens it again
        await main.close()

    run_in_debug_loop(again())


def test_a_cursor_that_is_not_read(main: Any, tmp_path: Path) -> None:
    async def work() -> None:
        cursor = main.products.find().sort("price")
        assert "not open yet" in repr(cursor)
        assert cursor.last_token is None
        await cursor.close()
        assert await cursor.to_list() == []
        assert not (tmp_path / "data").exists()
        with pytest.raises(ValidationError, match="batch_size"):
            main.products.find().batch_size(0)
        with pytest.raises(ValidationError, match="limit"):
            await main.products.find().limit(-1).to_list()

    run_in_debug_loop(work())


def test_one_database_for_the_whole_program(main: Any, tmp_path: Path) -> None:
    database = main._sync
    cheap = main.products.where(t"price < 10")  # as at the top of a module

    @main.products.rule
    def price_must_not_be_negative(product: Any) -> bool:
        return bool(product.price >= 0)

    @main.products.update
    async def raise_price(product: Any) -> None:
        product.price += 1

    assert repr(main) == "<AsyncDatabase of the setup file, not open yet>"
    assert pickle.loads(pickle.dumps(senorita.asyncio.db)) is senorita.asyncio.db
    assert copy.copy(senorita.asyncio.db) is senorita.asyncio.db
    assert copy.copy(senorita.asyncio.db).products is senorita.asyncio.db.products
    assert not (tmp_path / "data").exists()

    async def work() -> int:
        names = ["Mug", "Pen", "Ink"]
        if not await main.products.count():
            await asyncio.gather(*(main.products.add(name=name, price=5) for name in names))
        with pytest.raises(ValidationError, match="price must not be negative"):
            await main.products.add(name="Bad", price=-1)
        assert await raise_price(cheap) == 3
        assert database._is_open
        assert main.cluster.sync is database.cluster
        assert (await main.cluster.health())["status"] == "ok"
        return int(await cheap.sum("price"))

    assert asyncio.run(work()) == 18
    assert database.products.count() == 3  # the same database, without asyncio
    assert asyncio.run(work()) == 21  # in another event loop
    asyncio.run(main.close())
    assert not database._is_open
    assert asyncio.run(work()) == 24  # it opens again
    database.close()
    assert asyncio.run(work()) == 27
    asyncio.run(main.close())
    asyncio.run(main.close())


def test_two_event_loops_at_once(main: Any) -> None:
    results = []

    async def work(n: int) -> None:
        await asyncio.gather(*(main.items.add(n=n) for _ in range(50)))

    threads = [
        threading.Thread(target=lambda n=n: results.append(asyncio.run(work(n)))) for n in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(results) == 4
    assert main._sync.items.group("n").count() == dict.fromkeys(range(4), 50)


def test_a_cluster_in_several_event_loops() -> None:
    cluster = asyncio.run(_opened())
    items = cluster["main"]["items"]

    async def work(n: int) -> None:
        await asyncio.gather(*(items.insert_one({"n": n}) for _ in range(20)))
        async with cluster.transaction() as txn:
            await txn["main"]["items"].insert_one({"n": n})
        assert len(await items.find({"n": n}).to_list()) == 21

    asyncio.run(work(0))
    threads = [threading.Thread(target=lambda n=n: asyncio.run(work(n))) for n in range(1, 5)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert cluster.sync["main"]["items"].count() == 5 * 21
    asyncio.run(cluster.close())


async def _opened() -> senorita.AsyncCluster:
    return await senorita.open_async()


def test_a_mistake_in_the_setup_file(main: Any, tmp_path: Path) -> None:
    (tmp_path / "senorita.toml").write_text("[collections.products]\nkye = 'x'", encoding="utf-8")

    async def work() -> None:
        for use in (main.products.count, main.products.find().to_list, main.__aenter__):
            with pytest.raises(senorita.ConfigurationError, match="kye"):
                await use()

    asyncio.run(work())


def test_a_block(main: Any, tmp_path: Path) -> None:
    """As in the ``lifespan`` of a web application."""

    async def work() -> None:
        async with main as db:
            assert (tmp_path / "data").exists()
            await db.products.add(name="Mug")
        assert not main._sync._is_open

    run_in_debug_loop(work())
