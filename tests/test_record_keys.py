"""The key of a collection: the field that identifies a record (M7 design, step 7b)."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import itertools
import os
import random
import re
import string
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import RFC_4122, UUID, uuid4

import pytest

import senorita
from senorita import (
    ASC,
    DESC,
    AlreadyExistsError,
    DuplicateKeyError,
    ReturnDocument,
    ValidationError,
    trusted,
)

from ._clusters import CATALOG, create, damage, pages
from .conftest import DISK_CONFIG
from .test_planner import _filter, _record, _sort

# --- new ids ---------------------------------------------------------------------------------

LETTERS = "".join(c for c in string.digits + string.ascii_letters if c not in "0OIl")


def test_new_ids() -> None:
    before = [senorita.new_id() for _ in range(5000)]
    time.sleep(0.02)  # some steps of the time later
    ids = before + [senorita.new_id() for _ in range(5000)]
    assert all(len(i) == 16 and set(i) <= set(LETTERS) for i in ids)
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)
    assert all(i[0].isalpha() for i in ids)  # no spreadsheet takes one for a number
    assert before[-1][:7] < ids[-1][:7]
    # What follows the time cannot be guessed from the id before.
    steps = {b[7:11] for a, b in itertools.pairwise(ids) if a[:7] != b[:7]}
    assert len(steps) > 1


def test_new_ids_from_many_threads() -> None:
    def make(_: int) -> list[str]:
        return [senorita.new_id() for _ in range(2000)]

    with ThreadPoolExecutor(8) as pool:
        made = list(pool.map(make, range(8)))
    assert all(ids == sorted(ids) for ids in made)
    assert len({i for ids in made for i in ids}) == 16_000


def test_new_uuids() -> None:
    start = time.time_ns() // 1_000_000
    made = [senorita.uuid7() for _ in range(10_000)]
    assert all(type(i) is UUID and i.version == 7 and i.variant == RFC_4122 for i in made)
    assert made == sorted(set(made))
    # The time comes first; many ids in one millisecond may take a few of the next.
    assert start <= made[0].int >> 80 <= made[-1].int >> 80 < time.time_ns() // 1_000_000 + 1000

    with ThreadPoolExecutor(8) as pool:
        several = list(pool.map(lambda _: [senorita.uuid7() for _ in range(2000)], range(8)))
    assert all(ids == sorted(ids) for ids in several)
    assert len({i for ids in several for i in ids}) == 16_000


# --- records without their key ---------------------------------------------------------------


def test_a_collection_with_the_key_id_gives_ids(cluster: senorita.Cluster) -> None:
    orders = cluster["shop"].create_collection("orders", key="id")
    record = {"n": 1}
    first = orders.insert_one(record).inserted_id
    assert type(first) is str
    assert len(first) == 16
    assert record == {"n": 1}  # the caller's own dict stays as it is
    assert orders.find_one({"id": first}) == {"id": first, "n": 1}
    rest = orders.insert_many([{"n": n} for n in range(2, 6)]).inserted_ids
    assert [first, *rest] == sorted([first, *rest])  # by age, also in the collection
    assert [d["n"] for d in orders.find(sort="id")] == [1, 2, 3, 4, 5]
    assert not orders.find(sort="id").explain().sort_in_memory
    # The program can give ids of its own, of any kind.
    for own in (7, "seven", 7.5, Decimal("0.1"), uuid4(), b"7", dt.date(2026, 1, 1)):
        assert orders.insert_one({"n": 0, "id": own}).inserted_id == own
        assert orders.find_one({"id": own}) == {"id": own, "n": 0}
    out = orders.update_one({"n": 99}, {"$set": {"new": True}}, upsert=True)
    assert orders.find_one({"id": out.upserted_id}) == {"id": out.upserted_id, "n": 99, "new": True}
    assert len(out.upserted_id) == 16
    # A field called _id is nothing special here.
    assert "_id" not in orders.find_one({"id": first})  # type: ignore[operator]
    orders.update_one({"id": first}, {"$set": {"_id": 5}})
    assert orders.find_one({"_id": 5}) == {"id": first, "n": 1, "_id": 5}
    assert cluster.check(deep=True)["ok"]


def test_every_other_key_must_be_given(cluster: senorita.Cluster) -> None:
    products = cluster["shop"].create_collection("products", key="name")
    needs = r"a record of shop\.products needs its key, the field 'name'"
    for handle in (products, cluster["shop"]["products"]):
        for call in (
            lambda c=handle: c.insert_one({"price": 1}),
            lambda c=handle: c.insert_one({"_id": 1}),
            lambda c=handle: c.insert_many([{"name": "a"}, {"price": 1}]),
            lambda c=handle: c.update_one({"price": 1}, {"$set": {"a": 1}}, upsert=True),
            lambda c=handle: c.replace_one({"price": 1}, {"a": 1}, upsert=True),
        ):
            with pytest.raises(ValidationError, match=needs):
                call()
    assert products.count() == 0
    for wrong in (None, True, ["a"], {"a": 1}, float("nan")):
        with pytest.raises(ValidationError, match="name must"):
            products.insert_one({"name": wrong})
    products.insert_one({"price": 35, "name": "Desk lamp"})
    assert products.find_one() == {"name": "Desk lamp", "price": 35}
    assert list(products.find_one() or {}) == ["name", "price"]  # the key comes first
    with pytest.raises(DuplicateKeyError, match=r"duplicate name in shop\.products") as taken:
        products.insert_one({"name": "Desk lamp"})
    assert taken.value.key == "Desk lamp"
    with pytest.raises(DuplicateKeyError, match="duplicate name in the batch: records 0 and 1"):
        products.insert_many([{"name": "a"}, {"name": "a"}])
    # An upsert takes it from the filter.
    out = products.update_one({"name": "Mug"}, {"$set": {"price": 7}}, upsert=True)
    assert out.upserted_id == "Mug"
    out = products.replace_one({"name": "Pen"}, {"price": 1}, upsert=True)
    assert out.upserted_id == "Pen"
    out = products.replace_one({"price": 2}, {"name": "Ink", "price": 2}, upsert=True)
    assert out.upserted_id == "Ink"
    assert sorted(d["name"] for d in products.find()) == ["Desk lamp", "Ink", "Mug", "Pen"]


def test_the_key_of_a_record_never_changes(cluster: senorita.Cluster) -> None:
    products = cluster["shop"].create_collection("products", key="name")
    products.insert_one({"name": "Mug", "price": 7})
    stays = "'name' is the key of a record and cannot change"
    for handle in (products, cluster["shop"]["products"]):
        for update in (
            {"$set": {"name": "Cup"}},
            {"$set": {"name": "Mug"}},
            {"$unset": {"name": 1}},
            {"$inc": {"name": 1}},
            {"$push": {"name.x": 1}},
            t"name = 'Cup'",
            t"del name",
        ):
            for call in (handle.update_one, handle.update_many, handle.find_one_and_update):
                with pytest.raises(ValidationError, match=stays):
                    call({"price": 7}, update)
        with pytest.raises(ValidationError, match=stays):
            handle.replace_one({"price": 7}, {"name": "Cup"})
        assert handle.replace_one({"price": 7}, {"name": "Mug", "price": 7}).matched_count == 1
        assert handle.replace_one({"price": 7}, {"price": 7}).matched_count == 1
    assert products.find().to_list() == [{"name": "Mug", "price": 7}]


# --- the key of a collection -----------------------------------------------------------------


def test_a_collection_keeps_its_key(cluster: senorita.Cluster) -> None:
    shop = cluster["shop"]
    shop.create_collection("products", key="name").insert_one({"name": "Mug"})
    assert shop.create_collection("products", key="name", exist_ok=True).count() == 1
    assert shop.create_collection("products", exist_ok=True).count() == 1
    with pytest.raises(AlreadyExistsError, match="already exists"):
        shop.create_collection("products", key="name")
    for other in ("_id", "id"):
        with pytest.raises(AlreadyExistsError, match=f"exists with the key 'name', not '{other}'"):
            shop.create_collection("products", key=other, exist_ok=True)
    shop["plain"].insert_one({"_id": 1})
    assert shop.create_collection("plain", key="_id", exist_ok=True).count() == 1
    with pytest.raises(AlreadyExistsError, match="exists with the key '_id', not 'name'"):
        shop.create_collection("plain", key="name", exist_ok=True)
    for wrong in ("", "a.b", "$a", "a\0", 5):
        with pytest.raises(ValidationError, match="field name"):
            shop.create_collection("wrong", key=wrong)  # type: ignore[arg-type]
    assert not shop["wrong"].exists()
    renamed = shop["products"].rename("goods")
    with pytest.raises(ValidationError, match="needs its key"):
        renamed.insert_one({})
    assert renamed.find_one({"name": "Mug"}) == {"name": "Mug"}
    renamed.truncate()
    with pytest.raises(ValidationError, match="needs its key"):
        renamed.insert_one({})
    renamed.drop()
    renamed.insert_one({"price": 1})  # a new collection, made by its first record
    assert type((renamed.find_one() or {})["_id"]) is UUID


def test_the_key_as_an_index(cluster: senorita.Cluster) -> None:
    coll = cluster["db"].create_collection("things", key="name")
    coll.insert_many([{"name": f"{n:03}", "n": n % 10} for n in range(200)])
    assert coll.list_indexes() == [
        {"name": "_id_", "key": [("name", 1)], "unique": True, "multikey": False}
    ]
    assert coll.create_index("name") == "_id_"
    assert coll.create_index([("name", DESC)]) == "name_-1"  # as with _id
    coll.drop_index("name_-1")
    with pytest.raises(ValidationError, match="the index on the key cannot be dropped"):
        coll.drop_index("_id_")
    with pytest.raises(ValidationError, match="which is not name"):
        coll.create_index("name", expire_after="1h")
    for query, plan, examined in [
        ({"name": "007"}, "IDHACK", 1),
        ({"name": "007", "n": 7}, "IDHACK", 1),
        ({"name": trusted({"$in": ["007", "008", "x"]})}, "IDHACK", 2),
        ({"name": trusted({"$gte": "190"})}, "COLLSCAN", 10),
        ({"name": trusted({"$regex": "^19"})}, "COLLSCAN", 10),
        ({"_id": "007"}, "COLLSCAN", 200),
    ]:
        for hint in (None, "_id_"):
            explain = coll.find(query, hint=hint).explain()
            assert (explain.plan, explain.records_examined) == (plan, examined), (query, hint)
    assert not coll.find(sort=[("name", DESC)]).explain().sort_in_memory
    assert coll.find(sort=[("name", DESC)], limit=2).explain().records_examined == 2
    # Pages go by the key, if nothing else is said.
    page = coll.find({"n": 3}, sort="name", limit=3)
    seen = [d["name"] for d in page]
    while page.last_token is not None:
        page = cluster["db"]["things"].find({"n": 3}, after=page.last_token, limit=3)
        seen += [d["name"] for d in page]
    assert seen == [f"{n:03}" for n in range(3, 200, 10)]
    with pytest.raises(ValidationError, match="invalid pagination token"):
        cluster["db"]["things"].find(after="x").to_list()


def test_projections_keep_the_key(cluster: senorita.Cluster) -> None:
    coll = cluster["db"].create_collection("things", key="name")
    coll.insert_one({"name": "a", "x": 1, "y": 2, "_id": 3})
    for handle in (coll, cluster["db"]["things"]):  # one knows the key, the other finds out
        for projection, want in [
            (["x"], {"name": "a", "x": 1}),
            ([], {"name": "a"}),
            ({"x": 1, "name": 0}, {"x": 1}),
            ({"name": 1}, {"name": "a"}),
            ({"name": 0}, {"x": 1, "y": 2, "_id": 3}),
            ({"x": 0}, {"name": "a", "y": 2, "_id": 3}),
            ({"x": 0, "name": 0}, {"y": 2, "_id": 3}),
            ({"_id": 0}, {"name": "a", "x": 1, "y": 2}),
            # A habit of those who know MongoDB, where only _id can be left out.
            ({"_id": 0, "x": 1}, {"name": "a", "x": 1}),
            ({"_id": 0, "name": 1}, {"name": "a"}),
            ({"_id": 0, "name": 0, "x": 1}, {"x": 1}),
            ({"_id": 0, "x": 0}, {"name": "a", "y": 2}),
        ]:
            handle._key = "_id"
            assert handle.find_one({"name": "a"}, projection) == want
            handle._key = "_id"
            assert handle.find_one({"x": 1}, projection) == want
            handle._key = "_id"
            assert handle.find({}, projection).to_list() == [want]
            handle._key = "_id"
            found = handle.find_one_and_update({"x": 1}, {"$set": {"y": 2}}, projection=projection)
            assert found == want
        for projection in ({"_id": 1, "x": 0}, {"y": 0, "x": 1}, {"_id": 0, "y": 0, "x": 1}):
            with pytest.raises(ValidationError, match=r"except for 'name', the key"):
                handle.find({}, projection)


def test_records_expire_with_any_key(cluster: senorita.Cluster) -> None:
    sessions = cluster["app"].create_collection("sessions", key="token")
    sessions.create_index("seen", expire_after="1h")
    sessions.create_index("user", unique=True)
    old = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    sessions.insert_many([{"token": t, "user": t, "seen": old} for t in ("a", "b", "c")])
    assert sessions.count() == 0
    assert sessions.find_one({"token": "a"}) is None
    assert sessions.update_one({"token": "a"}, {"$set": {"x": 1}}).matched_count == 0
    assert sessions.delete_one({"token": "a"}).deleted_count == 0
    now = dt.datetime.now(dt.UTC)
    sessions.insert_one({"token": "a", "user": "a", "seen": now})  # takes its place
    sessions.insert_one({"token": "d", "user": "b", "seen": now})  # its unique value
    assert sorted(d["token"] for d in sessions.find()) == ["a", "d"]
    assert sessions._delete_expired(10) == 1
    assert cluster.check(deep=True)["ok"]


def _shop(cluster: senorita.Cluster) -> dict[str, list[dict[str, Any]]]:
    """Collections with three kinds of keys, and what is in them."""
    shop = cluster["shop"]
    products = shop.create_collection("products", key="name")
    # The title is always the same as the name, and only one of them is the key.
    products.insert_many([{"title": f"p{n}", "n": n, "name": f"p{n}"} for n in range(300)])
    products.create_index("n", unique=True)
    shop.create_collection("orders", key="id").insert_many([{"n": n} for n in range(300)])
    shop["old"].insert_many([{"id": n, "_id": n} for n in range(300)])
    return _records(cluster, "shop")


def _records(cluster: senorita.Cluster, name: str) -> dict[str, list[dict[str, Any]]]:
    database = cluster[name]
    return {c: database[c].find().to_list() for c in database.list_collections()}


def test_backups_keep_the_keys(tmp_path: Path) -> None:
    with create(tmp_path / "c") as cluster:
        want = _shop(cluster)
        cluster.backup(tmp_path / "b")
    senorita.restore(tmp_path / "b", tmp_path / "r")
    with create(tmp_path / "r") as cluster:
        assert _records(cluster, "shop") == want
        _check_keys(cluster["shop"], "products", "orders", "old")


def test_salvaging_keeps_the_keys(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with create(path) as cluster:
        want = _shop(cluster)
    report = senorita.salvage(path, tmp_path / "s")
    assert (report.lost, report.notes) == (0, [])
    with create(tmp_path / "s") as cluster:
        assert _records(cluster, "shop") == want
        _check_keys(cluster["shop"], "products", "orders", "old")
        assert cluster["shop"]["products"].find({"n": 7}).explain().winning_index == "n_1"
    # Without the catalog, the records themselves show which field is the key.
    for file in (path / "wal").iterdir():
        file.unlink()
    for page, (_, tree) in pages(path).items():
        if tree == CATALOG:
            damage(path, page)
    senorita.salvage(path, tmp_path / "t")
    with create(tmp_path / "t") as cluster:
        found = _records(cluster, "salvaged")
        names = {
            name: next(old for old, records in want.items() if records == found[name])
            for name in found
        }
        assert sorted(names.values()) == ["old", "orders", "products"]
        new = {old: name for name, old in names.items()}
        _check_keys(cluster["salvaged"], new["products"], new["orders"], new["old"])


def _check_keys(database: senorita.Database, products: str, orders: str, old: str) -> None:
    for name, key in ((products, "name"), (orders, "id"), (old, "_id")):
        assert database[name].list_indexes()[0]["key"] == [(key, 1)]
    with pytest.raises(ValidationError, match="needs its key"):
        database[products].insert_one({"title": "x", "n": 1000})
    assert len(database[orders].insert_one({}).inserted_id) == 16
    assert type(database[old].insert_one({}).inserted_id) is UUID


def test_ndjson_goes_by_the_key(cluster: senorita.Cluster, tmp_path: Path) -> None:
    products = cluster["shop"].create_collection("products", key="name")
    products.insert_many([{"name": f"p{n}", "n": n} for n in range(50)])
    file = tmp_path / "products.ndjson"
    assert products.export_ndjson(file) == 50
    copy = cluster["shop"].create_collection("copy", key="name")
    copy.insert_many([{"name": "p7", "n": -7, "more": 1}, {"name": "own"}])
    with pytest.raises(DuplicateKeyError):
        copy.import_ndjson(file)
    result = copy.import_ndjson(file, mode="replace")
    assert (result.inserted, result.replaced) == (49, 1)
    assert copy.count() == 51
    assert copy.find_one({"name": "p7"}) == {"name": "p7", "n": 7}
    with pytest.raises(ValidationError, match="needs its key"):
        copy.import_ndjson(io.StringIO('{"n": 1}'), mode="replace")
    # Into a collection that gives ids.
    orders = cluster["shop"].create_collection("orders", key="id")
    assert orders.import_ndjson(file, mode="replace").inserted == 50
    assert all(len(d["id"]) == 16 for d in orders.find())


# --- the same as with _id --------------------------------------------------------------------


class Pair:
    """Two collections with the same records: one with ``_id``, and one with the
    key ``name``. What the first one does, the second one has to do, too."""

    def __init__(self, cluster: senorita.Cluster) -> None:
        self.colls = [
            (cluster["db"]["plain"], "_id"),
            (cluster["db"].create_collection("named", key="name"), "name"),
        ]

    def __call__(self, call: Callable[[Any, Callable[[Any], Any]], Any]) -> Any:
        answers = []
        for coll, key in self.colls:
            try:
                answer = call(coll, lambda spec, key=key: _named(spec, "_id", key))
            except senorita.SenoritaError as exc:
                text = str(exc).replace("db.named", "db.plain").replace("'name'", "'_id'")
                answer = type(exc).__name__, text.replace("duplicate name", "duplicate _id")
            answers.append(_named(answer, key, "_id"))
        assert answers[0] == answers[1]
        return answers[0]


def _named(spec: Any, old: str, new: str) -> Any:
    """``spec`` (a filter, an update, a sort, records...) with another name for the key."""
    if type(spec) is dict:
        return {new if k == old else k: _named(v, old, new) for k, v in spec.items()}
    if type(spec) in (list, tuple):
        return type(spec)(_named(v, old, new) for v in spec)
    return new if type(spec) is str and spec == old else spec


UPDATES: list[Any] = [
    {"$set": {"a": 1}},
    {"$set": {"n.x": 2}, "$inc": {"b": 1}},
    {"$inc": {"b": 2}},
    {"$push": {"arr": 2}},
    {"$unset": {"c": 1}},
    {"$set": {"_id": 5}},
    t"a = 3; arr.append(1)",
]
PROJECTIONS: list[Any] = [
    None,
    ["a"],
    {"a": 0},
    {"_id": 0},
    {"_id": 1},
    {"_id": 0, "b": 1},
    {"_id": 0, "b": 0},
]


def _step(rng: random.Random, both: Pair) -> None:
    """One operation of any kind, and two reads."""
    ids = rng.sample(range(60), 3)
    by_id = rng.choice(
        [
            {"_id": ids[0]},
            {"_id": float(ids[0])},
            {"_id": trusted({"$in": ids})},
            {"_id": trusted({"$gte": ids[0]}), "a": 1},
            {"$or": [{"_id": ids[0]}, {"_id": ids[1]}, {"a": 1}]},
            {"_id": trusted({"$ne": ids[0]})},
            {"_id": "x"},
        ]
    )
    where: dict[str, Any] = rng.choice([by_id, _filter(rng)])
    sort, projection, update = _sort(rng), rng.choice(PROJECTIONS), rng.choice(UPDATES)
    record = _record(rng, ids[1])
    another = {**record, "_id": ids[2]}
    without = {name: value for name, value in record.items() if name != "_id"}
    new = rng.choice([record, without])
    # Only _id and id are made for a record that comes without them.
    upsert = rng.random() < 0.3 and type(where.get("_id")) in (int, float, str)
    many = rng.random() < 0.3 and not upsert
    after = rng.choice([ReturnDocument.BEFORE, ReturnDocument.AFTER])
    operations: list[Callable[[Any, Callable[[Any], Any]], Any]] = [
        lambda c, k: c.insert_one(k(record)).inserted_id,
        lambda c, k: c.insert_many([k(record), k(another)]).inserted_ids,
        lambda c, k: c.find_one(k(where), k(projection), sort=k(sort)),
        lambda c, k: (c.count(k(where)), c.distinct("a", k(where))),
        lambda c, k: vars_of(
            (c.update_many if many else c.update_one)(k(where), k(update), upsert=upsert)
        ),
        lambda c, k: vars_of(c.replace_one(k(where), k(new), upsert=upsert)),
        lambda c, k: c.find_one_and_update(
            k(where), k(update), projection=k(projection), sort=k(sort), return_document=after
        ),
        lambda c, k: c.find_one_and_replace(
            k(where), k(without), projection=k(projection), return_document=after
        ),
        lambda c, k: c.find_one_and_delete(k(where), projection=k(projection)),
        lambda c, k: c.delete_one(k(where)).deleted_count,
        lambda c, k: list(c.aggregate([{"$match": k(where)}, {"$count": "n"}])),
    ]
    both(rng.choice(operations))
    both(lambda c, k: c.find(k(where), k(projection), sort=k(sort), limit=9).to_list())
    both(lambda c, k: c.find(k(where), sort=k(sort)).explain().to_dict())


@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_any_key_does_what_id_does(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    both = Pair(cluster)
    records = [_record(rng, i) for i in range(40)]
    both(lambda c, k: c.insert_many(k(records)).inserted_ids)
    both(lambda c, k: c.create_index("a"))
    both(lambda c, k: c.create_index(k([("b", DESC), ("_id", ASC)]), name="b_key"))
    both(lambda c, k: c.create_index("arr"))
    for _ in range(100):
        _step(rng, both)
    everything = both(lambda c, k: c.find(sort=k([("_id", 1)])).to_list())
    assert len(everything) > 10
    assert cluster.check(deep=True)["ok"]


def vars_of(result: Any) -> dict[str, Any]:
    return {name: getattr(result, name) for name in type(result).__slots__}


# --- handles that know another key -----------------------------------------------------------

LINE = '{"_id": 1, "id": 1, "name": "a", "x": 0}'
OPERATIONS: list[tuple[str, Callable[[Any], Any]]] = [
    ("insert_one", lambda c: c.insert_one({"name": "new", "_id": 77}).inserted_id),
    ("insert_many", lambda c: c.insert_many([{"name": "new", "_id": 77}]).inserted_ids),
    ("find_one", lambda c: c.find_one({"name": "a"})),
    ("find_one, by _id", lambda c: c.find_one({"_id": 1})),
    ("find_one, sorted", lambda c: c.find_one({"name": "a"}, ["x"], sort="name")),
    ("find", lambda c: c.find({"name": "a"}, ["x"]).to_list()),
    ("find, by _id", lambda c: c.find({"_id": 1}, {"_id": 0}).to_list()),
    ("pages", lambda c: c.find(after=c.find(sort="x", limit=1).last_token, sort="x").to_list()),
    ("explain", lambda c: c.find({"name": "a"}).explain().to_dict()),
    ("count", lambda c: c.count({"_id": trusted({"$gt": 1})})),
    ("distinct", lambda c: sorted(c.distinct("x", {"name": "b"}))),
    ("aggregate", lambda c: list(c.aggregate([{"$match": {"name": "a"}}]))),
    ("update_one", lambda c: vars_of(c.update_one({"name": "a"}, {"$set": {"x": 5}}))),
    ("update_one, by _id", lambda c: vars_of(c.update_one({"_id": 1}, {"$set": {"x": 5}}))),
    ("update_many", lambda c: vars_of(c.update_many({"name": "a"}, t"x += 1"))),
    ("the key", lambda c: vars_of(c.update_one({"x": 1}, {"$set": {"name": "z"}}))),
    ("the _id", lambda c: vars_of(c.update_one({"x": 1}, {"$set": {"_id": 9}}))),
    ("upsert", lambda c: vars_of(c.update_one({"name": "n", "_id": 9}, t"x = 1", upsert=True))),
    ("replace_one", lambda c: vars_of(c.replace_one({"name": "a"}, {"name": "a", "x": 6}))),
    ("replace_one, _id", lambda c: vars_of(c.replace_one({"_id": 1}, {"_id": 1, "x": 6}))),
    ("and update", lambda c: c.find_one_and_update({"x": 1}, t"x = 9", projection=["x"])),
    ("and replace", lambda c: c.find_one_and_replace({"x": 1}, {"y": 1}, projection=["x"])),
    ("and delete", lambda c: c.find_one_and_delete({"name": "a"}, projection={"_id": 0})),
    ("delete_one", lambda c: c.delete_one({"name": "a"}).deleted_count),
    ("delete_one, by _id", lambda c: c.delete_one({"_id": 1}).deleted_count),
    ("delete_many", lambda c: c.delete_many({"_id": trusted({"$lt": 2})}).deleted_count),
    ("create_index", lambda c: c.create_index("name")),
    ("create_index, _id", lambda c: c.create_index("_id")),
    ("list_indexes", lambda c: c.list_indexes()),
    ("expire_after", lambda c: c.create_index("name", expire_after=1)),
    ("import", lambda c: vars_of(c.import_ndjson(io.StringIO(LINE), mode="replace"))),
]


@pytest.mark.parametrize("now", ["_id", "name", "id"])
@pytest.mark.parametrize(("name", "call"), OPERATIONS, ids=[name for name, _ in OPERATIONS])
def test_a_handle_finds_out_that_the_key_is_another_one(
    cluster: senorita.Cluster, name: str, call: Callable[[Any], Any], now: str
) -> None:
    def make(key: str) -> None:
        cluster.drop_database("db")
        coll = cluster["db"].create_collection("things", key=key)
        coll.insert_many([{"id": i, "_id": i, "name": n, "x": i} for i, n in enumerate("abc", 1)])

    def run(handle: Any) -> Any:
        try:
            return call(handle)
        except senorita.SenoritaError as exc:
            return type(exc), str(exc)

    def everything() -> Any:
        return cluster["db"]["things"].find(sort="name").to_list()

    def settled(answer: Any) -> str:
        """New ids are not the same twice."""
        return re.sub(rf"'[{LETTERS}]{{16}}'", "'a new id'", repr(answer))

    make(now)
    knows = cluster["db"]["things"]
    assert knows.find_one({"x": 1}) is not None
    assert knows._key == now
    want = settled((run(knows), everything()))
    for before in {"_id", "name", "id"} - {now}:
        make(before)
        handle = cluster["db"]["things"]
        assert handle.find_one({"x": 1}) is not None
        assert handle._key == before
        make(now)  # behind its back
        assert settled((run(handle), everything())) == want, (name, before)


def test_transactions_and_new_collections(cluster: senorita.Cluster) -> None:
    with cluster.transaction() as txn:
        mine = txn["shop"].create_collection("products", key="name")
        mine.insert_one({"name": "Mug"})
        with pytest.raises(ValidationError, match="needs its key"):
            mine.insert_one({"price": 1})
        assert mine.find_one({"name": "Mug"}, {"name": 1}) == {"name": "Mug"}
        assert not cluster["shop"]["products"].exists()
    products = cluster["shop"]["products"]
    assert products.find().to_list() == [{"name": "Mug"}]
    # In one transaction the collection is made again with another key, and
    # another one still sees the old collection.
    old, new = cluster.transaction(), cluster.transaction()
    assert old["shop"]["products"].find_one({"name": "Mug"}, []) == {"name": "Mug"}
    new["shop"].drop_collection("products")
    new["shop"].create_collection("products", key="id")
    made = new["shop"]["products"].insert_one({"name": "Mug"}).inserted_id
    new.commit()
    assert old["shop"]["products"].find_one({"name": "Mug"}, []) == {"name": "Mug"}
    old.rollback()
    assert products.find_one({"name": "Mug"}, []) == {"id": made}


def test_threads_and_a_collection_that_changes_its_key(tmp_path: Path) -> None:
    """While one thread makes the collection again and again with other keys,
    the others get what fits to one of them, or an error that says so."""
    with senorita.open_cluster(tmp_path / "c", create=True, config=DISK_CONFIG) as cluster:
        shop = cluster["shop"]
        stop = threading.Event()
        wrong: list[Any] = []

        def work(number: int) -> None:
            coll = shop["things"]  # one handle for the whole time
            rng = random.Random(number)
            while not stop.is_set():
                n = rng.randrange(5)
                with contextlib.suppress(DuplicateKeyError):
                    coll.insert_one({"name": n, "id": n, "x": n})
                found = coll.find_one({"name": n}, ["x"])
                if found is not None and (found["x"] != n or len(found) != 2):
                    wrong.append(found)
                coll.update_one({"id": n}, {"$inc": {"y": 1}})
                coll.delete_one({"_id": n})

        with ThreadPoolExecutor(4) as pool:
            jobs = [pool.submit(work, n) for n in range(3)]
            for turn in range(60):
                shop.drop_collection("things")
                with contextlib.suppress(AlreadyExistsError):  # a record was faster
                    shop.create_collection("things", key=("name", "id", "_id")[turn % 3])
            stop.set()
            for job in jobs:
                job.result()
        assert not wrong
        assert cluster.check(deep=True)["ok"]
