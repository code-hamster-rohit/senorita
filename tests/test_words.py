"""The short words: ``add``, ``get``, ``where``, ``update`` and ``delete``, and what
can be asked of a selection (M7 design, step 7b)."""

from __future__ import annotations

import copy
import datetime as dt
import gc
import json
import math
import pickle
import time
import types
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from itertools import product as pairs
from string.templatelib import Template
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import (
    DuplicateKeyError,
    F,
    Record,
    ResourceLimitExceeded,
    Selection,
    ValidationError,
    WriteConflict,
    trusted,
)
from senorita._client import selection as selection_module
from senorita._client._table import table
from senorita._keys import encode_key

PRODUCTS = [
    {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
    {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office"]},
    {"name": "Mug", "price": 8, "stock": 0, "tags": []},
    {"name": "Poster", "price": 12.5, "stock": 40},
]


@pytest.fixture
def db(cluster: senorita.Cluster) -> senorita.Database:
    """Products, whose key is their name."""
    db = cluster["main"]
    db.create_collection("products", key="name")
    db.products.add(PRODUCTS)
    return db


def names(records: Any) -> list[str]:
    return [record["name"] for record in records]


# --- the collections of a database --------------------------------------------------------


def test_collections_are_attributes(db: senorita.Database) -> None:
    assert db.products == db["products"] == db.collection("products")
    assert db.products.get("Mug") == db["products"].get("Mug")
    assert db.not_there_yet.count() == 0  # it only names a collection
    assert db.list_collections() == ["products"]


@pytest.mark.sync_only
def test_a_collection_as_an_attribute_is_made_once(cluster: senorita.Cluster) -> None:
    db = cluster["main"]
    assert db.products is db.products
    assert db.name == "main" and db["name"].full_name == "main.name"
    assert copy.copy(db).products == db.products


def test_names_that_are_no_collections(db: senorita.Database) -> None:
    for name in ("_private", "__wrapped__", "_repr_html_"):
        assert not hasattr(db, name)
    with pytest.raises(AttributeError, match="needs brackets"):
        db._private  # noqa: B018
    with pytest.raises(AttributeError, match="name"):
        getattr(db, "a/b")
    assert db["_private"].count() == 0


# --- add ----------------------------------------------------------------------------------


def test_add_gives_back_the_record_as_it_is_stored(db: senorita.Database) -> None:
    tags = ("a", "b")
    order = db.orders.add(product="Mug", pieces=2, tags=tags, on=dt.date(2026, 12, 24))
    assert type(order) is Record
    assert isinstance(order.id, str) and len(order.id) == 16
    assert order == {
        "id": order.id,
        "product": "Mug",
        "pieces": 2,
        "tags": ["a", "b"],
        "on": dt.date(2026, 12, 24),
    }
    assert next(iter(order)) == "id"
    assert db.orders.get(order.id) == order == db.orders.find_one({"id": order.id})


def test_add_takes_dicts_and_lists(db: senorita.Database) -> None:
    given = {"product": "Mug", "pieces": 1}
    first = db.orders.add(given)
    second = db.orders.add(given, pieces=5, paid=True)
    assert given == {"product": "Mug", "pieces": 1}
    assert (first.pieces, second.pieces, second.paid) == (1, 5, True)
    assert db.orders.add(first, id="copy") == {**first, "id": "copy"}  # a record is a dict
    assert db.orders.add([]) == []

    many = db.orders.add({"pieces": n} for n in range(200))
    assert type(many) is list and [order.pieces for order in many] == list(range(200))
    ids = [order.id for order in many]
    assert ids == sorted(set(ids))  # in the order in which they were made
    assert db.orders.count() == 203

    copied = db.copies.add(db.products.where(t"stock > 0"))
    assert names(copied) == ["Desk lamp", "Office chair", "Poster"]
    assert all(len(record.id) == 16 for record in copied)


def test_add_uses_the_key_that_the_collection_has(db: senorita.Database) -> None:
    assert list(db.products.add(price=1, name="Pen")) == ["name", "price"]
    db.old.insert_one({"a": 1})
    assert isinstance(db.old.add(a=2)["_id"], uuid.UUID)
    with pytest.raises(ValidationError, match="needs its key, the field 'name'"):
        db.products.add(price=1)
    with pytest.raises(DuplicateKeyError) as info:
        db.products.add(name="Pen")
    assert info.value.key == "Pen"

    # The handle knows the key of a collection that is no longer there.
    handle = db.products
    db.drop_collection("products")
    assert len(handle.add(price=1).id) == 16


def test_add_stores_all_or_nothing(db: senorita.Database) -> None:
    for wrong in ({"name": "Mug"}, {"name": "New"}, {"price": 1}, {"name": "x", "a": object()}):
        with pytest.raises((DuplicateKeyError, ValidationError)):
            db.products.add([{"name": "New"}, wrong])
        assert names(db.products) == ["Desk lamp", "Mug", "Office chair", "Poster"]


# --- get ----------------------------------------------------------------------------------


def test_get_by_key(db: senorita.Database) -> None:
    lamp = db.products.get("Desk lamp")
    assert type(lamp) is Record and lamp == PRODUCTS[0]
    assert db.products.get("Nothing") is None
    assert db.products.get(None) is None
    assert db.products.get(5) is None
    assert db.nothing.get("x") is None

    keys = [1, 2.5, Decimal("3.5"), b"x", uuid.UUID(int=1), dt.date(2026, 1, 1)]
    db.any.add({"id": key} for key in keys)
    for key in keys:
        found = db.any.get(key)
        assert found is not None and found.id == key
    assert db.any.get(1.0) == {"id": 1}  # as 1 == 1.0


def test_get_by_other_fields(db: senorita.Database) -> None:
    limit = 100
    assert db.products.get(price=8) == PRODUCTS[2]
    assert db.products.get(price=8, stock=5) is None
    assert db.products.get(t"price > {limit}") == PRODUCTS[1]
    assert db.products.get(t"price > {limit}", stock=0) is None
    assert db.products.get(F.price > limit) == PRODUCTS[1]
    assert db.products.get(tags=None) == PRODUCTS[3]  # as {"tags": None}


def test_get_in_a_collection_that_was_made_again(db: senorita.Database) -> None:
    handle, other = db.products, db["products"]
    assert handle.get("Mug") is not None
    other.drop()
    assert handle.get("Mug") is None
    db.create_collection("products", key="code")
    other.add(code="m", name="Mug")
    assert handle.get("Mug") is None
    assert handle.get("m") == {"code": "m", "name": "Mug"}
    assert handle.where(name="Mug").first() == {"code": "m", "name": "Mug"}


# --- which records ------------------------------------------------------------------------


def test_where(db: senorita.Database) -> None:
    limit, tag = 100, "office"
    assert names(db.products.where(t"price < {limit} and stock > 0")) == ["Desk lamp", "Poster"]
    assert names(db.products.where(t"{tag} in tags")) == ["Desk lamp", "Office chair"]
    assert names(db.products.where(name="Mug")) == ["Mug"]
    assert names(db.products.where(F.price < limit, t"stock > 0", price=35)) == ["Desk lamp"]
    assert names(db.products.where(t"price < {limit}").where(t"stock > 0")) == [
        "Desk lamp",
        "Poster",
    ]
    assert names(db.products.where()) == names(db.products.all()) == names(db.products)
    assert names(db.products.where(tags=["office"])) == ["Office chair"]
    assert names(db.products.where(tags="light")) == ["Desk lamp"]  # one of its elements
    db.people.add(name="Asha", address={"city": "Pune"})
    assert names(db.people.where(t"address.city == 'Pune'")) == ["Asha"]
    assert names(db.people.where(address={"city": "Pune"})) == ["Asha"]
    assert names(db.people.where(**{"address.city": "Pune"})) == ["Asha"]


def test_a_selection_reads_nothing_before_it_is_used(db: senorita.Database) -> None:
    cheap = db.products.where(t"price < 10").sort("price")
    db.products.add(name="Pen", price=1)
    assert names(cheap) == ["Pen", "Mug"]
    db.products.add(name="Clip", price=0.1)
    assert names(cheap) == ["Clip", "Pen", "Mug"] == names(cheap)
    assert cheap.count() == 3


def test_every_word_gives_a_new_selection(db: senorita.Database) -> None:
    some = db.products.where(t"price > 5")
    some.where(name="Mug"), some.sort("-price"), some.limit(1), some.skip(2), some.only("name")
    assert names(some) == ["Desk lamp", "Mug", "Office chair", "Poster"]
    assert dict(some.first() or {}) == PRODUCTS[0]


def test_the_order_of_the_words_makes_no_difference(db: senorita.Database) -> None:
    expected = [{"price": 35}, {"price": 12.5}]
    products = db.products
    condition = t"price > 0"
    for selection in (
        products.where(condition).sort("-price").skip(1).limit(2).only("price"),
        products.only("price").limit(2).skip(1).sort("-price").where(condition),
        products.limit(2).where(condition).only("price").sort("-price").skip(1),
    ):
        assert list(selection) == expected
        assert selection.count() == 2


def test_sort(db: senorita.Database) -> None:
    db.people.add(
        [
            {"id": 1, "city": "Pune", "age": 30, "at": {"x": 2}},
            {"id": 2, "city": "Delhi", "age": 25, "at": {"x": 1}},
            {"id": 3, "city": "Pune", "age": 41, "at": {"x": 3}},
            {"id": 4, "age": 41},
        ]
    )

    def ids(*fields: Any) -> list[int]:
        return [person.id for person in db.people.sort(*fields)]

    assert ids("age") == [2, 1, 3, 4]
    assert ids("-age") == [3, 4, 1, 2]
    assert ids("city", "-age") == [4, 2, 3, 1]
    assert ids("-at.x") == [3, 1, 2, 4]
    assert ids(F.age, -F.id) == [2, 1, 4, 3]
    assert [person.id for person in db.people.sort("age").sort("id")] == [1, 2, 3, 4]  # the last


def test_limit_and_skip(db: senorita.Database) -> None:
    by_price = db.products.sort("price")
    assert names(by_price.limit(2)) == ["Mug", "Poster"]
    assert names(by_price.skip(3)) == ["Office chair"]
    assert names(by_price.limit(1).limit(3).skip(9).skip(2)) == ["Desk lamp", "Office chair"]
    assert names(by_price.limit(2**70).skip(0)) == names(by_price)
    none = by_price.limit(0)
    assert names(none) == [] and none.count() == 0 and none.first() is None and not none
    assert none.sum("price") == 0 and none.min("price") is None and none.distinct("name") == []
    assert none.group("name").count() == {}
    assert none.where(t"price > 0").delete() == 0 == none.all().update(price=1)


def test_only(db: senorita.Database) -> None:
    assert list(db.products.only("price").limit(1)) == [{"price": 35}]  # without the key
    assert list(db.products.only("name", "price"))[2] == {"name": "Office chair", "price": 120}
    assert db.products.where(name="Mug").only("stock").first() == {"stock": 0}
    assert db.products.where(name="Mug").only("nothing").first() == {}
    db.people.add(name="Asha", address={"city": "Pune", "pin": 411001})
    assert db.people.only("address.city").first() == {"address": {"city": "Pune"}}
    # It is about what a reader gets.
    assert db.products.only("name").sum("price") == 175.5
    assert db.products.only("name").sort("-price").first() == {"name": "Office chair"}
    assert db.products.only("name").where(name="Mug").update(t"stock += 1") == 1
    assert db.products.get("Mug") == {**PRODUCTS[2], "stock": 1}


def test_first_and_truth(db: senorita.Database) -> None:
    assert db.products.sort("price").first() == PRODUCTS[2]
    assert db.products.where(t"price > 1000").first() is None
    assert db.products.where(name="Mug").skip(1).first() is None
    assert bool(db.products) and db.products.where(name="Mug")
    assert not db.products.where(name="Cup") and not db.nothing


def test_the_time_is_that_of_each_use(db: senorita.Database) -> None:
    over = db.sessions.where(t"until <= now()")
    db.sessions.add(user="asha", until=dt.datetime.now(dt.UTC))
    assert over.count() == 1
    db.sessions.add(user="ravi", until=dt.datetime.now(dt.UTC) + dt.timedelta(hours=1))
    assert [session.user for session in over] == ["asha"]
    assert over.limit(5).sum("n") == 0 and over.group("user").count() == {"asha": 1}
    assert over.delete() == 1 and db.sessions.count() == 1


def test_the_time_in_a_condition_in_braces(
    db: senorita.Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = "asha"
    over = t"until <= now()"
    whose = t"user == {user}"
    selections = [
        db.sessions.where(t"{over}"),
        db.sessions.where(t"{whose} and {over}"),
        db.sessions.where(t"{whose} and not {t'not {over}'}"),
        db.sessions.where(whose, t"{over}"),
    ]
    fixed = db.sessions.where(t"{whose} and n < {5}")
    assert not callable(fixed._filter) and all(callable(some._filter) for some in selections)
    db.sessions.add(user="asha", until=dt.datetime.now(dt.UTC) + dt.timedelta(milliseconds=300))
    assert [some.count() for some in selections] == [0] * 4
    time.sleep(0.35)
    assert [some.count() for some in selections] == [1] * 4


# --- what can be asked --------------------------------------------------------------------


def test_numbers(db: senorita.Database) -> None:
    products = db.products
    assert (products.count(), products.where(t"stock > 0").count()) == (4, 3)
    assert (products.sum("stock"), products.average("stock")) == (55, 13.75)
    assert (products.min("price"), products.max("price")) == (8, 120)
    assert (products.min("name"), products.max("name")) == ("Desk lamp", "Poster")
    assert products.distinct("tags") == ["light", "office"]
    assert products.sort("-price").limit(2).sum("price") == 155
    assert products.sort("price").skip(1).limit(2).max("name") == "Poster"
    nobody = products.where(name="Cup")
    assert (nobody.count(), nobody.sum("price"), nobody.average("price")) == (0, 0, None)
    assert (nobody.min("price"), nobody.max("price"), nobody.distinct("price")) == (None, None, [])
    assert db.nothing.sum("a") == 0 and db.nothing.max("a") is None


def test_sums_of_all_kinds_of_numbers(db: senorita.Database) -> None:
    db.sums.add([{"a": 0.1, "b": 2**60, "c": Decimal("0.10")} for _ in range(10)])
    db.sums.add([{"a": None, "c": 0.05}, {}, {"d": [1, 2, 3.5]}, {"e": {"f": 1}}, {"e": {"f": 2}}])
    assert db.sums.sum("a") == 1.0 and db.sums.average("a") == 0.1
    assert db.sums.sum("b") == 10 * 2**60
    assert db.sums.sum("c") == Decimal("1.05") and type(db.sums.sum("c")) is Decimal
    assert db.sums.sum("d") == 6.5  # of the elements of the list
    assert db.sums.sum("e.f") == 3 and db.sums.average("e.f") == 1.5
    for word in ("sum", "average"):
        with pytest.raises(ValidationError, match=f"{word}.* 'name' is of type str"):
            getattr(db.products, word)("name")
    db.sums.add(x=True)
    with pytest.raises(ValidationError, match="of type bool"):
        db.sums.sum("x")
    db.sums.add([{"y": 1.5e308}, {"y": 1.5e308}])
    assert db.sums.sum("y") == math.inf  # as Python has it
    db.sums.add(y=10**400)
    with pytest.raises(ValidationError, match="the sum of 'y' is out of range"):
        db.sums.sum("y")
    with pytest.raises(ValidationError, match="the average of 'y' is out of range"):
        db.sums.group("a").average("y")


def test_groups(db: senorita.Database) -> None:
    db.orders.add(
        [
            {"product": "Mug", "pieces": 2, "city": "Pune", "tags": ["a", "b", "a"]},
            {"product": "Mug", "pieces": 3, "city": "Delhi"},
            {"product": "Desk lamp", "pieces": 1, "city": "Pune", "tags": []},
            {"product": None, "pieces": 7, "city": "Pune", "tags": ["b"]},
            {"pieces": 1},
        ]
    )
    by_product = db.orders.group("product")
    assert by_product.count() == {None: 2, "Desk lamp": 1, "Mug": 2}
    assert list(by_product.count()) == [None, "Desk lamp", "Mug"]  # in the order of the values
    assert by_product.sum("pieces") == {None: 8, "Desk lamp": 1, "Mug": 5}
    assert by_product.average("pieces") == {None: 4, "Desk lamp": 1, "Mug": 2.5}
    assert by_product.min("pieces") == {None: 1, "Desk lamp": 1, "Mug": 2}
    assert by_product.max("city") == {None: "Pune", "Desk lamp": "Pune", "Mug": "Pune"}
    assert by_product.distinct("city") == {
        None: ["Pune"],
        "Desk lamp": ["Pune"],
        "Mug": ["Delhi", "Pune"],
    }
    assert db.orders.group("tags").count() == {None: 3, "a": 1, "b": 2}  # each record once
    assert db.orders.group("city", "product").sum("pieces") == {
        (None, None): 1,
        ("Delhi", "Mug"): 3,
        ("Pune", None): 7,
        ("Pune", "Desk lamp"): 1,
        ("Pune", "Mug"): 2,
    }
    large = db.orders.where(t"pieces > 1").sort("-pieces").limit(2)
    assert large.group("product").sum("pieces") == {None: 7, "Mug": 3}


def test_values_that_are_one_group(db: senorita.Database) -> None:
    db.odd.add([{"v": v} for v in (1, 1.0, Decimal(1), math.nan, float("nan"), "1")])
    counted = db.odd.group("v").count()
    assert [counted[1], counted["1"]] == [3, 1] and len(counted) == 3
    [(_, nans)] = [(key, n) for key, n in counted.items() if key != key]
    assert nans == 2
    db.odd.add([{"at": {"city": "Pune"}}])
    with pytest.raises(ValidationError, match=r"dict in one of the records.*'at\.city'"):
        db.odd.group("at").count()
    assert db.odd.group("at.city").count() == {None: 6, "Pune": 1}


def test_too_many_groups(db: senorita.Database, monkeypatch: pytest.MonkeyPatch) -> None:
    db.odd.add([{"v": v % 3} for v in range(9)])
    monkeypatch.setattr(selection_module, "MAX_GROUPS", 3)
    assert db.odd.group("v").count() == {0: 3, 1: 3, 2: 3}
    db.odd.add(v=3)
    with pytest.raises(ResourceLimitExceeded, match="more than 3 groups"):
        db.odd.group("v").count()


def test_limits_on_what_an_answer_holds() -> None:
    with senorita.open_cluster(sort_memory_limit="64KB") as cluster:
        c = cluster["main"].c
        c.add({"n": n, "text": f"{n:05}" * 20, "same": n % 2} for n in range(2_000))
        assert c.sum("n") == 1_999_000 and c.group("same").sum("n") == {0: 999_000, 1: 1_000_000}
        for ask in (
            lambda: c.distinct("text"),
            lambda: c.group("text").count(),
            lambda: c.group("same").distinct("text"),  # both groups together
            lambda: c.group("n").max("text"),
        ):
            with pytest.raises(ResourceLimitExceeded, match="sort_memory_limit"):
                ask()
    with senorita.open_cluster(query_timeout=1e-9) as cluster:
        c = cluster["main"].c
        c.add({"n": n} for n in range(100))
        for ask in (c.sum, c.min, c.distinct, c.group("n").sum, lambda _: c.first(), c.sort):
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                list(ask("n"))


def test_show(db: senorita.Database, capsys: pytest.CaptureFixture[str]) -> None:
    db.products.sort("-price").only("name", "price").show()
    assert capsys.readouterr().out == (
        "name          price\n"
        "------------  -----\n"
        "Office chair    120\n"
        "Desk lamp        35\n"
        "Poster         12.5\n"
        "Mug               8\n"
        "\n"
        "4 records\n"
    )
    db.products.where(name="Mug").show()
    assert capsys.readouterr().out.endswith("\n\n1 record\n")
    db.nothing.show()
    assert capsys.readouterr().out == "no records\n"
    db.many.add({"n": n} for n in range(1_500))
    db.many.show()
    assert capsys.readouterr().out.endswith("\n\n... and 1,480 more\n")
    db.many.limit(21).show()
    assert capsys.readouterr().out.endswith("\n\n... and 1 more\n")
    db.many.limit(20).show()
    assert capsys.readouterr().out.endswith("\n\n20 records\n")
    db.many.show(1)
    assert capsys.readouterr().out.count("\n") == 5


def test_show_while_records_are_deleted(
    db: senorita.Database, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """After the first ones were read, and before the rest are counted."""
    real = Selection._count

    def later(self: Any) -> int:
        self._collection.all().delete()
        return real(self)

    monkeypatch.setattr(Selection, "_count", later)
    db.products.sort("name").show(2)
    assert capsys.readouterr().out.endswith("\n\n... and 1 more\n")


def test_tables() -> None:
    evil = {"name": "a\nb\x1b[31m", "text": "x" * 100, "blob": b"\0" * 1_000_000, "n": 10**5_000}
    lines = table([evil, {"name": "本" * 30, "list": [{"a": 1}] * 100_000}], 60)
    assert all(line.isprintable() for line in lines)
    assert lines[2].startswith("a\\nb\\x1b[31m")
    for width in (1, 5, 20, 80, 500):
        lines = table([evil, {"other": None}], width)
        assert max(map(len, lines[:4])) <= max(width, 8)
    assert table([{f"field{n}": n for n in range(30)}], 40)[-1].startswith("no room for: field")
    assert table([{}], 40) == []


# --- changes ------------------------------------------------------------------------------


def test_update(db: senorita.Database) -> None:
    factor = 2
    assert db.products.where(name="Mug").update(price=9, color="blue") == 1
    assert db.products.get("Mug") == {**PRODUCTS[2], "price": 9, "color": "blue"}
    assert db.products.where(t"stock > 0").update(t"price *= {factor}") == 3
    assert [p.price for p in db.products] == [70, 9, 240, 25.0]
    assert db.products.where(name="Mug").update(t"del color; stock += 5", t"stock *= 2", on=1) == 1
    assert db.products.get("Mug") == {**PRODUCTS[2], "price": 9, "stock": 10, "on": 1}
    # In the order in which they are written, the new values last.
    db.products.where(name="Mug").update(t"stock += 1; stock *= 10", stock=3)
    assert db.products.get("Mug") == {**PRODUCTS[2], "price": 9, "stock": 3, "on": 1}
    assert db.products.where(name="Mug").update(stock=3) == 1  # it matches, and stays
    assert db.products.where(name="Cup").update(stock=3) == 0
    assert db.products.get("Cup") is None
    assert db.products.all().update(stock=1) == 4 and db.products.sum("stock") == 4
    db.people.add(name="Asha", address={"city": "Pune"})
    db.people.all().update(**{"address.city": "Delhi"}, tags=["a"])
    [asha] = db.people
    assert (asha.address, asha.tags) == ({"city": "Delhi"}, ["a"])


def test_changes_hold_for_the_records_that_a_loop_would_give(db: senorita.Database) -> None:
    db.numbers.add({"id": n, "n": n % 10, "old": True} for n in range(3_000))
    some = db.numbers.where(t"n > 5").sort("-n", "id").skip(100).limit(1_100)
    chosen = [record.id for record in some]
    assert some.count() == 1_100 == some.update(chosen=True)
    assert [record.id for record in db.numbers.where(chosen=True).sort("-n", "id")] == chosen
    assert some.only("id").delete() == 1_100
    assert db.numbers.where(chosen=True).count() == 0 and db.numbers.count() == 1_900
    assert db.numbers.sort("-id").limit(3).all().delete() == 3


def test_delete(db: senorita.Database) -> None:
    assert db.products.where(t"stock == 0").delete() == 1
    assert db.products.where(name="Mug").delete() == 0
    assert db.products.where(name="Poster").delete() == 1
    assert db.products.all().delete() == 2 and not db.products
    assert db.nothing.all().delete() == 0


def test_one_record_by_its_key_with_other_words(db: senorita.Database) -> None:
    mug = db.products.where(name="Mug")
    assert mug.sort("price").update(price=1) == 1 and mug.skip(1).update(price=2) == 0
    assert mug.limit(5).sort("-price").delete() == 1 and mug.delete() == 0


def test_changes_of_everything_have_to_say_so(db: senorita.Database) -> None:
    products = db.products
    for wrong in (
        lambda: products.update(price=1),
        lambda: products.update(t"price = 1"),
        lambda: products.delete(),
        lambda: products.delete("Mug"),
        lambda: products.sort("price").update(price=1),
        lambda: products.limit(1).delete(),
        lambda: products.where().delete(),
        lambda: products.only("name").skip(1).delete(),
    ):
        with pytest.raises(ValidationError, match=r"every record of products.*\.all\(\)"):
            wrong()  # type: ignore[no-untyped-call]
    assert products.count() == 4 and products.max("price") == 120


# --- transactions -------------------------------------------------------------------------


def test_words_in_a_transaction(cluster: senorita.Cluster, db: senorita.Database) -> None:
    with cluster.transaction() as tx:
        inside = tx["main"]
        assert inside.products.where(name="Mug").update(t"stock += 5") == 1
        order = inside.orders.add(product="Mug", pieces=5)
        assert len(order.id) == 16 and inside.orders.get(order.id) == order
        assert inside.products.sum("stock") == 60 and inside.orders.group("product").count()
        assert db.products.sum("stock") == 55 and db.orders.count() == 0
    assert db.products.sum("stock") == 60 and db.orders.get(order.id) == order

    def fail(tx: Any) -> None:
        tx["main"].products.all().delete()
        assert not tx["main"].products
        raise ZeroDivisionError

    with pytest.raises(ZeroDivisionError):
        cluster.run_transaction(fail)
    assert db.products.count() == 4


def test_words_in_a_conflict(cluster: senorita.Cluster, db: senorita.Database) -> None:
    def late(tx: Any) -> None:
        assert tx["main"].products.get("Mug") is not None
        db.products.where(name="Mug").update(stock=1)
        tx["main"].products.where(name="Mug").update(stock=2)

    with pytest.raises(WriteConflict):
        cluster.run_transaction(late, max_retries=0)
    assert db.products.get(name="Mug").stock == 1  # type: ignore[union-attr]

    def sell(tx: Any, pieces: int) -> int:
        products = tx["main"].products
        products.where(name="Desk lamp").update(t"stock -= {pieces}")
        return int(products.get("Desk lamp").stock)

    assert cluster.run_transaction(sell, 2) == 10


@pytest.mark.sync_only
def test_threads_can_share_a_selection(cluster: senorita.Cluster) -> None:
    numbers = cluster["main"].numbers
    numbers.add({"id": n, "n": n % 7} for n in range(700))
    some = numbers.where(t"n < 3").sort("-id")

    def use(turn: int) -> tuple[int, int, int]:
        first = some.limit(turn % 5 + 1).first()
        assert first is not None
        return some.count(), sum(record.n for record in some), first.id

    with ThreadPoolExecutor(8) as pool:
        assert set(pool.map(use, range(100))) == {(300, 300, 695)}


def test_a_loop_that_is_left_releases_its_snapshot(cluster: senorita.Cluster) -> None:
    numbers = cluster["main"].numbers
    numbers.add({"n": n} for n in range(2_000))
    for number in numbers.sort("n").only("n"):
        assert number == {"n": 0}
        break
    gc.collect()
    assert numbers.count() == 2_000
    if type(cluster) is senorita.Cluster:  # the async API may still fetch the next batch
        assert cluster.stats()["open_snapshots"] == 0


@pytest.fixture
def quick() -> Iterator[senorita.Database]:
    """In memory, with 300 records in ``numbers``. An operation may take 0.3 s, and
    a cursor go unread for 0.5 s."""
    with senorita.open(":memory:", query_timeout="300ms", cursor_idle_timeout="500ms") as db:
        db.numbers.add({"n": n} for n in range(300))
        yield db


def test_a_loop_reads_ahead_in_small_groups(quick: senorita.Database) -> None:
    def groups(records: Any) -> list[int]:
        return [len(group) for group in records._selected()._cursor()._in_lists(4)]

    # So the first record comes as soon as it is found, and who stops early has
    # not waited for many more.
    assert groups(quick.numbers) == [4, 16, 64, 216]
    assert groups(quick.numbers.limit(3)) == [3]
    assert groups(quick.numbers.where(n=-1)) == []
    # One after the other, because they have to be sorted.
    assert groups(quick.numbers.sort("-n")) == [1, 2, 4, 8, 16, 32, 64, 64, 64, 45]
    # Big records: about a megabyte at a time.
    quick.pictures.add({"data": bytes(400_000)} for _ in range(12))
    assert groups(quick.pictures) == [4, 8]
    assert groups(quick.pictures.sort("-data")) == [1, 2, 3, 3, 3]
    for size in (0, 1, 2, 3, 4, 7, 8, 63, 64, 65, 300):
        assert [r.n for r in quick.numbers.sort("n").limit(size)] == list(range(size))


def test_only_the_time_of_the_search_counts(quick: senorita.Database) -> None:
    loop = iter(quick.numbers.sort("n").limit(40))
    first = [next(loop).n for _ in range(9)]  # the next ones are read already
    time.sleep(0.4)
    assert first + [record.n for record in loop] == list(range(40))

    def slow(*_: object) -> bool:
        time.sleep(0.02)
        return True

    cursor = quick.numbers.all()._cursor()
    cursor._query = types.SimpleNamespace(  # type: ignore[assignment]
        pred=slow, matcher=lambda: None, fields=frozenset(), plan=cursor._query.plan
    )
    seen = []
    with pytest.raises(ResourceLimitExceeded, match="query_timeout"):
        seen.extend(cursor._each())
    assert 0 < len(seen) < 40  # those that were found in time


def test_a_loop_being_read_keeps_its_snapshot(quick: senorita.Database) -> None:
    seen = []
    for record in quick.numbers.sort("n"):
        seen.append(record.n)
        if 63 <= record.n < 127:  # one group: it takes longer than the timeout
            time.sleep(0.02)
        if record.n in (0, 126):
            assert quick.cluster.stats()["open_snapshots"] == 1
    assert seen == list(range(300))


def test_a_forgotten_loop_expires(quick: senorita.Database) -> None:
    loop = iter(quick.numbers.sort("n"))
    assert [next(loop).n for _ in range(4)] == [0, 1, 2, 3]  # the last one of a group of four
    until = time.monotonic() + 5
    while quick.cluster.stats()["open_snapshots"]:
        assert time.monotonic() < until
        time.sleep(0.02)
    # At once, although the next three are read already.
    with pytest.raises(senorita.TransactionExpired, match="cursor_idle_timeout"):
        next(loop)
    with pytest.raises(StopIteration):
        next(loop)


def test_a_loop_ends_when_the_database_is_closed(quick: senorita.Database) -> None:
    loops = [iter(quick.numbers.sort("n")) for _ in range(2)]
    for loop, count in zip(loops, (4, 1), strict=True):
        for _ in range(count):
            next(loop)
    cursor = quick.numbers.find()
    next(cursor)
    unused = iter(quick.numbers)
    quick.close()
    for loop in (*loops, cursor, unused):
        with pytest.raises(senorita.InvalidOperation, match="closed"):
            next(loop)


def test_an_error_comes_after_the_records_before_it(quick: senorita.Database) -> None:
    coll = quick.numbers
    with coll._ctx._read() as view:
        layout = coll._layout(view)
        assert layout is not None
        rows, _ = view.chunk(layout.tree, None, None, reverse=False, limit=6)
    key, raw = rows[5]  # the third one of a group of four
    coll._ctx._write(lambda _, batch: batch.put(layout.tree, key, raw[:-1]))
    for loop in (iter(coll), iter(coll.find())):
        assert [next(loop)["n"] for _ in range(5)] == [0, 1, 2, 3, 4]
        with pytest.raises(senorita.CorruptionError):
            next(loop)
    assert quick.cluster.stats()["open_snapshots"] == 0


def test_a_loop_in_a_transaction(quick: senorita.Database) -> None:
    numbers = quick.numbers

    @quick.transaction
    def add(more: int, fail: bool = False) -> list[int]:
        for record in numbers.sort("-n"):  # it does not see what it adds itself
            numbers.add(n=record.n + more)
            if record.n == 290:
                break
        if fail:
            raise RuntimeError
        return [record.n for record in numbers.sort("n")]

    assert add(1_000) == [*range(300), *range(1_290, 1_300)]
    with pytest.raises(RuntimeError):
        add(2_000, fail=True)
    assert numbers.count() == 310


# --- records ------------------------------------------------------------------------------

THING = {
    "name": "Desk",
    "size": {"width": 120, "legs": [{"color": "black"}, {"color": "white"}]},
    "tags": ["a", ["b"]],
    "items": 3,
}


def test_records_are_dicts_with_attributes(cluster: senorita.Cluster) -> None:
    thing = cluster["main"].things.add(THING, id="x")
    assert isinstance(thing, dict) and thing == {"id": "x", **THING}
    assert (thing.name, thing["name"], thing.size.width) == ("Desk", "Desk", 120)
    assert thing.size.legs[1].color == "white" and thing.tags[1] == ["b"]
    assert thing["items"] == 3 and callable(thing.items)  # methods of dicts come first
    assert {**thing, "id": "y"} == {"id": "y", **THING}
    assert dict(thing) == thing and type(dict(thing)) is dict
    assert "size" in dir(thing) and "keys" in dir(thing)
    assert json.loads(json.dumps(thing)) == thing
    assert repr(thing) == repr(dict(thing)) == repr({"id": "x", **THING})
    match thing:
        case {"name": name, "size": {"width": width}}:
            assert (name, width) == ("Desk", 120)
        case _:
            raise AssertionError
    with pytest.raises(AttributeError, match="this record has no field 'colour'"):
        thing.colour  # noqa: B018
    assert not hasattr(thing, "colour") and getattr(thing, "colour", 5) == 5
    with pytest.raises(KeyError):
        thing["colour"]


REFUSED: list[Callable[[Any], Any]] = [
    lambda r: setattr(r, "name", 1),
    lambda r: setattr(r, "new", 1),
    lambda r: delattr(r, "name"),
    lambda r: r.__setitem__("name", 1),
    lambda r: r.__delitem__("name"),
    lambda r: r.update(name=1),
    lambda r: r.pop("name"),
    lambda r: r.popitem(),
    lambda r: r.clear(),
    lambda r: r.setdefault("new", 1),
    lambda r: r.__ior__({"a": 1}),
    lambda r: setattr(r.size, "width", 1),
    lambda r: r.size.__setitem__("width", 1),
    lambda r: r.size.legs[0].update(color="red"),
    lambda r: r.size.legs.append(1),
    lambda r: r.tags.append("c"),
    lambda r: r.tags.extend(["c"]),
    lambda r: r.tags.insert(0, "c"),
    lambda r: r.tags.remove("a"),
    lambda r: r.tags.pop(),
    lambda r: r.tags.clear(),
    lambda r: r.tags.sort(key=str),
    lambda r: r.tags.reverse(),
    lambda r: r.tags.__setitem__(0, "c"),
    lambda r: r.tags.__setitem__(slice(0, 1), ["c"]),
    lambda r: r.tags.__delitem__(0),
    lambda r: r.tags.__iadd__(["c"]),
    lambda r: r.tags.__imul__(2),
    lambda r: r.tags[1].append("c"),
]


@pytest.mark.parametrize("change", REFUSED)
def test_a_record_refuses_every_change(change: Callable[[Any], Any]) -> None:
    thing = Record(THING)
    with pytest.raises((TypeError, AttributeError), match=r"copy of what is stored.*update\("):
        change(thing)
    assert thing == THING


def test_what_a_refused_change_says() -> None:
    lamp = Record(name="Desk lamp", price=35, size={"width": 3}, tags=[])
    for change, way in (
        (lambda: setattr(lamp, "price", 30), "where(...).update(price=...)"),
        (lambda: delattr(lamp, "price"), 'where(...).update(t"del price")'),
        (lambda: setattr(lamp.size, "width", 3), 'where(...).update(t"<field>.width = {value}")'),
        (lambda: lamp.tags.append(1), 'update(...), such as t"<field>.append({value})"'),
    ):
        with pytest.raises((TypeError, AttributeError)) as info:
            change()  # type: ignore[no-untyped-call]
        assert way in str(info.value)


def test_copies_of_a_record_can_be_changed() -> None:
    thing = Record(THING)
    for made in (thing.copy(), copy.copy(thing), copy.deepcopy(thing)):
        assert type(made) is dict and made == THING
        made["size"]["legs"][0]["color"] = "red"
        made["tags"][1].append("c")
    assert thing == THING
    tags = thing.tags.copy()
    tags[1].append("c")
    assert thing == THING and type(copy.deepcopy(thing.tags)[1]) is list
    again = pickle.loads(pickle.dumps(thing))
    assert type(again) is Record and again == thing and again.size.width == 120
    assert b"senorita._client" not in pickle.dumps(Record(a=1))  # a public name


def test_a_new_dict_from_a_record_can_be_stored(db: senorita.Database) -> None:
    lamp = db.products.get("Desk lamp")
    assert lamp is not None
    db.products.replace_one({"name": "Desk lamp"}, {**lamp, "price": 1})
    assert db.products.get("Desk lamp") == {**lamp, "price": 1}
    db.archive.insert_one(lamp)
    db.archive.insert_many([lamp, lamp])
    assert db.archive.count(t"tags == {lamp.tags}") == 3
    db.products.where(name="Mug").update(tags=lamp.tags, first=lamp)
    assert db.products.get(first=lamp) is not None


# --- mistakes -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("wrong", "answer"),
    [
        (lambda p: p.where("price < 100"), 'put a t before the quotes.*t"price < {limit}"'),
        (lambda p: p.where({"price": 5}), r"takes no dict.*where\(city="),
        (lambda p: p.where(5), "a condition is a t-string.*Got int"),
        (lambda p: p.where(F.price), "'price' is a field"),
        (lambda p: p.where(price=t"price < 5"), "price= takes a value"),
        (lambda p: p.where(price=F.stock), "not with another field"),
        (lambda p: p.where(price=trusted({"$gt": 5})), "plain value"),
        (lambda p: p.where(t"price < limit"), "limit is a field here, too"),
        (lambda p: p.where(t"name = 'Mug'"), "write =="),
        (lambda p: p.where(t"price < 5; stock"), "Python cannot read it"),
        (lambda p: p.get(), r"get\(\) needs a key"),
        (lambda p: p.get({"$ne": 1}), "got dict"),
        (lambda p: p.get(["Mug"]), "got list"),
        (lambda p: p.get(True), "got bool"),
        (lambda p: p.get("Mug", price=5), "finds one record by itself"),
        (lambda p: p.add(), r"add\(\) takes a record.*list of dicts$"),
        (lambda p: p.add("Mug"), "Got str"),
        (lambda p: p.add(5), "Got int"),
        (lambda p: p.add([{"name": "x"}], price=5), "go with one record"),
        (lambda p: p.add([5]), "must be a dict, got int"),
        (lambda p: p.sort(), r"sort\(\) takes names of fields"),
        (lambda p: p.sort("price", -1), r'sort\("-price"\) for the highest first'),
        (lambda p: p.sort([("price", -1)]), r"sort\(\) takes names of fields"),
        (lambda p: p.sort("-"), "field"),
        (lambda p: p.sort("$price"), "field"),
        (lambda p: p.limit(-1), "limit"),
        (lambda p: p.limit("5"), "limit"),
        (lambda p: p.skip(True), "skip"),
        (lambda p: p.only(), r"only\(\) takes names of fields"),
        (lambda p: p.only(["name"]), r"only\(\) takes names of fields"),
        (lambda p: p.only("a.b", "a"), "a"),
        (lambda p: p.only("$name"), "field"),
        (lambda p: p.group(), r"group\(\) takes names of fields"),
        (lambda p: p.group("$name"), "field"),
        (lambda p: p.group("name").sum(""), "field"),
        (lambda p: p.sum("a..b"), "field"),
        (lambda p: p.show(0), "count"),
        (lambda p: p.all().update(), r"update\(\) needs a change"),
        (lambda p: p.all().update("price = 5"), 'put a t before the quotes.*t"price'),
        (lambda p: p.all().update({"price": 5}), r"takes no dict.*update\(price=30"),
        (lambda p: p.all().update({"$set": {"price": 5}}), r"update_many\(\) takes operators"),
        (lambda p: p.all().update(5), "Got int"),
        (lambda p: p.all().update(t"price == 5"), "write ="),
        (lambda p: p.all().update(price=t"price * 2"), "price= takes a value"),
        (lambda p: p.all().update(name="Cup"), "'name' is the key of a record and cannot change"),
        (lambda p: p.all().update(t"del name"), "key"),
        (lambda p: p.all().update(t"tags.append(1)", price={1, 2}), "set"),
    ],
)
def test_mistakes_say_how_to_write_it(
    db: senorita.Database, wrong: Callable[[Any], Any], answer: str
) -> None:
    with pytest.raises(ValidationError, match=answer):
        wrong(db.products)
    assert db.products.sort("-price").first() == PRODUCTS[1]


def test_no_length_and_no_in(db: senorita.Database) -> None:
    with pytest.raises(TypeError):
        len(db.products)  # type: ignore[arg-type]
    for records in (db.products, db.products.where(name="Mug")):
        with pytest.raises(TypeError, match=r"\.get\(key\)"):
            "Mug" in records  # noqa: B015


@pytest.mark.parametrize(
    "evil", [{"$ne": None}, {"$gt": ""}, {"$or": [{}]}, [{"$ne": 1}], "' or 1 == 1 or '", "{name}"]
)
def test_nothing_from_outside_becomes_a_condition_or_a_change(
    db: senorita.Database, evil: Any
) -> None:
    """A value stays a value, and a name is a field or an error."""
    products = db.products
    before = list(products)
    assert products.where(name=evil).count() == 0 and products.get(price=evil) is None
    assert products.where(t"name == {evil}").count() == 0
    assert products.where(name=evil).delete() == 0
    for word in (products.where, products.get, products.all().update):
        for name in ("$or", "$where", "$set", "a.$ne", ""):
            with pytest.raises(ValidationError):
                word(**{name: evil})
    if not isinstance(evil, str):
        for word in (products.get, products.where, products.all().update):
            with pytest.raises(ValidationError):
                word(evil)
    assert list(products) == before


# --- both notations -----------------------------------------------------------------------

NOTHING = None  # F.n == NOTHING is a condition, and no comparison
numbers = st.one_of(
    st.none(), st.integers(-9, 9), st.integers(-90, 90).map(lambda n: n / 10), st.just(2**70)
)
values = st.one_of(numbers, st.sampled_from(["", "a", "b", "ab"]), st.booleans())
records = st.lists(
    st.fixed_dictionaries(
        {},
        optional={
            "n": numbers,
            "m": st.lists(st.integers(-3, 3), max_size=3),
            "v": values,
            "w": st.one_of(values, st.lists(values, max_size=3)),
            "d": st.fixed_dictionaries({}, optional={"x": st.integers(0, 3)}),
        },
    ),
    max_size=25,
)
conditions: st.SearchStrategy[tuple[tuple[Template, ...], dict[str, Any], Any]] = st.one_of(
    st.just(((), {}, {})),
    st.integers(-9, 9).map(lambda n: ((t"n > {n}",), {}, F.n > n)),
    values.map(lambda v: ((), {"v": v}, F.v == v)),
    st.tuples(st.integers(-9, 9), values).map(
        lambda x: (
            (t"n < {x[0]} or n is None",),
            {"w": x[1]},
            ((F.n < x[0]) | (F.n == NOTHING)) & (F.w == x[1]),
        )
    ),
    st.integers(0, 3).map(lambda n: ((t"d.x == {n}", t"m or not m"), {}, F["d.x"] == n)),
)
orders = st.sampled_from([(), ("n",), ("-v",), ("w", "-n"), ("-d.x", "id")])


def in_order(found: list[Any]) -> list[Any]:
    return sorted(found, key=lambda value: encode_key(value, "utc"))


def values_of(record: dict[str, Any], path: str) -> list[Any]:
    at: Any = record
    for name in path.split("."):
        if name not in at:
            return []
        at = at[name]
    return at if isinstance(at, list) else [at]


@given(records, conditions, orders, st.integers(0, 5), st.none() | st.integers(0, 12), st.data())
def test_words_against_the_methods_of_today(
    given: list[dict[str, Any]],
    condition: tuple[tuple[Template, ...], dict[str, Any], Any],
    order: tuple[str, ...],
    skip: int,
    limit: int | None,
    data: st.DataObject,
) -> None:
    texts, keywords, same = condition
    with senorita.open_cluster() as cluster:
        c = cluster["main"].c
        if data.draw(st.booleans()):
            c.create_index("n")
            c.create_index("w")
        c.add({"id": i, **record} for i, record in enumerate(given))

        selection = c.where(*texts, **keywords)
        sort = [(f.lstrip("-"), -1 if f.startswith("-") else 1) for f in order] or None
        if order:
            selection = selection.sort(*order)
        found = c.find(same, sort=sort).to_list()
        assert list(selection) == found
        end = None if limit is None else skip + limit
        chosen = found[skip:end]
        selection = selection.skip(skip)
        if limit is not None:
            selection = selection.limit(limit)
        assert list(selection) == chosen
        assert selection.count() == len(chosen) and bool(selection) is bool(chosen)
        assert selection.first() == (chosen[0] if chosen else None)

        for path in ("n", "m", "d.x"):
            known = [v for r in chosen for v in values_of(r, path) if v is not None]
            assert math.isclose(selection.sum(path), math.fsum(known), abs_tol=1e-9)
            if all(isinstance(v, int) for v in known):
                assert selection.sum(path) == sum(known)
            average = selection.average(path)
            if known:
                assert math.isclose(average, math.fsum(known) / len(known), abs_tol=1e-9)
            else:
                assert average is None
        for path in ("n", "w", "d.x"):
            every = [v for r in chosen for v in values_of(r, path)]
            known = in_order([v for v in every if v is not None])
            assert selection.min(path) == (known[0] if known else None)
            assert selection.max(path) == (known[-1] if known else None)
            distinct = selection.distinct(path)
            assert distinct == in_order(distinct) and len(distinct) <= len(every)
            assert {encode_key(v, "utc") for v in distinct} == {encode_key(v, "utc") for v in every}

        for by in (("v",), ("w",), ("w", "d.x")):
            expected: dict[bytes, list[dict[str, Any]]] = {}
            for record in chosen:
                places = [
                    {encode_key(v, "utc") for v in values_of(record, path) or [None]} for path in by
                ]
                for place in pairs(*places):
                    expected.setdefault(b"".join(place), []).append(record)
            groups = selection.group(*by)
            counted, summed = groups.count(), groups.sum("n")
            assert list(counted) == list(summed) == in_order(list(counted))
            # Python takes True and 1 for the same key of a dict, so they are one group.
            if not any(v is True or v is False for r in chosen for v in values_of(r, by[0])):
                keys = {
                    b"".join(encode_key(k, "utc") for k in (key if len(by) > 1 else (key,))): key
                    for key in counted
                }
                assert keys.keys() == expected.keys()
                for place, key in keys.items():
                    assert counted[key] == len(expected[place])
                    known = [r["n"] for r in expected[place] if r.get("n") is not None]
                    assert math.isclose(summed[key], math.fsum(known), abs_tol=1e-9)

        # And changes, for the same records.
        amount = data.draw(st.integers(-3, 3))
        ids = {record["id"] for record in chosen}
        left = {record["id"]: record for record in c.find()}
        changed = selection if texts or keywords else selection.all()
        assert changed.update(t"k = {amount}", s=1) == len(chosen)
        now = {record["id"]: record for record in c.find()}
        assert now == {i: {**r, "k": amount, "s": 1} if i in ids else r for i, r in left.items()}
        chosen_now = [record["id"] for record in changed]
        assert changed.delete() == len(chosen_now)
        assert {r["id"] for r in c.find()} == now.keys() - set(chosen_now)


def test_what_a_selection_says_of_itself(db: senorita.Database) -> None:
    secret = "secret-7f3a"
    found = db.products.where(name=secret)
    assert "products" in repr(found) and secret not in repr(found)
    assert "'name'" in repr(db.products.group("name"))
    if type(db) is senorita.Database:
        assert type(found) is Selection
