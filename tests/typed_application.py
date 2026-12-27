"""How a program with strict type checking sees Senorita: ``test_typing.py`` lets mypy
read this file. Nobody runs it."""

from decimal import Decimal
from typing import Any, Never, assert_type

import senorita
from senorita import F, Record, db
from senorita.asyncio import db as adb


@db.products.update
def take(product: Any, pieces: int, *, gift: bool = False) -> Decimal:
    product.stock -= pieces
    return Decimal(0) if gift else product.price * Decimal(pieces)


@db.transaction
def order(name: str, pieces: int) -> Decimal:
    return take(name, pieces)


@db.products.rule
def stock_must_not_be_negative(product: Any) -> bool:
    return bool(product.stock >= 0)


def with_threads(lamp: Record) -> None:
    assert_type(take("Desk lamp", 2), Decimal)
    assert_type(take(lamp, 2, gift=True), Decimal)
    assert_type(take(t"stock > {5}", 2), int)
    assert_type(take(F.stock > 5, 2), int)
    assert_type(take(db.products.where(stock=5), 2), int)
    assert_type(take.__name__, str)
    take("Desk lamp", "2")  # type: ignore[call-overload]
    take()  # type: ignore[call-overload]
    assert_type(order("Desk lamp", 2), Decimal)
    order(2, "Desk lamp")  # type: ignore[arg-type]
    assert_type(stock_must_not_be_negative(lamp), bool)
    assert_type(db.products.add(name="Mug", price=9), Record)
    assert_type(db.products.add([{"name": "Mug"}]), list[Record])
    assert_type(db.products.get("Mug"), Record | None)
    assert_type(db.products.where(t"price < {10}").first(), Record | None)
    assert_type(db.products.where(name="Mug").update(price=8), int)
    for record in db.products.where(name="Mug").sort("price"):
        assert_type(record, Record)


def without_where() -> None:
    assert_type(db.products.update(price=8), Never)


@adb.products.update
def take_in_a_thread(product: Any, pieces: int) -> Decimal:
    product.stock -= pieces
    return Decimal(pieces)


@adb.products.update
async def take_with_await(product: Any, pieces: int) -> Decimal:
    product.stock -= pieces
    await adb.orders.add(product=product.name, pieces=pieces)
    return Decimal(pieces)


@adb.transaction
async def order_with_await(name: str, pieces: int) -> Decimal:
    return await take_in_a_thread(name, pieces) + await take_with_await(name, pieces)


async def with_asyncio() -> None:
    assert_type(await take_in_a_thread("Desk lamp", 2), Decimal)
    assert_type(await take_with_await("Desk lamp", 2), Decimal)
    assert_type(await take_with_await(adb.products.where(stock=5), 2), int)
    assert_type(await order_with_await("Desk lamp", 2), Decimal)
    assert_type(await adb.products.get("Mug"), Record | None)
    async for record in adb.products.where(name="Mug"):
        assert_type(record, Record)


def as_a_document_database(cluster: senorita.Cluster) -> None:
    people = cluster["app"]["people"]
    assert_type(people.find_one({"_id": 1}), dict[str, Any] | None)
    assert_type(people.find(F.age > 30).to_list(), list[dict[str, Any]])
    with cluster.transaction() as txn:
        assert_type(txn, senorita.Transaction)
