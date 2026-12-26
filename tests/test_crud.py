"""Record-level CRUD, following the readme quick start."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import F, ReturnDocument, trusted
from senorita.errors import DuplicateKeyError, InvalidOperation, ValidationError
from senorita.storage import btree, memory


@pytest.fixture
def stocked(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_one({"_id": 1, "name": "Laptop", "price": 999.0, "tags": ["tech"], "stock": 5})
    coll.insert_many(
        [
            {"_id": 2, "name": "Mouse", "price": 19.9, "tags": ["tech"], "stock": 50},
            {"_id": 3, "name": "Desk", "price": 249.0, "tags": ["home"], "stock": 0},
        ]
    )
    return coll


def names(docs: Any) -> list[str]:
    return [d["name"] for d in docs]


# --- create -------------------------------------------------------------------------


def test_insert_generates_uuid7_and_keeps_caller_dict(coll: senorita.Collection) -> None:
    record = {"name": "Laptop"}
    result = coll.insert_one(record)
    assert isinstance(result.inserted_id, uuid.UUID) and result.inserted_id.version == 7
    assert record == {"name": "Laptop"}  # not mutated
    assert coll.find_one({"_id": result.inserted_id}) == {
        "_id": result.inserted_id,
        "name": "Laptop",
    }


def test_generated_ids_keep_insertion_order(coll: senorita.Collection) -> None:
    ids = coll.insert_many([{"i": i} for i in range(200)]).inserted_ids
    assert [d["i"] for d in coll.find()] == list(range(200))
    assert ids == sorted(ids)


def test_id_is_stored_first(coll: senorita.Collection) -> None:
    coll.insert_one({"a": 1, "_id": "x"})
    assert list(coll.find_one({})) == ["_id", "a"]  # type: ignore[arg-type]


def test_duplicate_id(stocked: senorita.Collection) -> None:
    with pytest.raises(DuplicateKeyError) as info:
        stocked.insert_one({"_id": 1})
    assert info.value.key == 1
    with pytest.raises(DuplicateKeyError):
        stocked.insert_one({"_id": 1.0})  # 1 == 1.0


def test_insert_many_is_atomic(coll: senorita.Collection) -> None:
    coll.insert_one({"_id": 5})
    with pytest.raises(DuplicateKeyError):
        coll.insert_many([{"_id": 1}, {"_id": 5}])
    with pytest.raises(DuplicateKeyError):
        coll.insert_many([{"_id": 2}, {"_id": 2}])
    with pytest.raises(ValidationError):
        coll.insert_many([{"_id": 3}, {"bad": {1, 2}}])
    assert coll.count() == 1


def test_the_key_comes_first(coll: senorita.Collection) -> None:
    coll.insert_many([{"a": 1, "_id": 5, "b": 2}, {"_id": 6, "a": 1}, {"b": 1, "a": 2}])
    assert [list(d) for d in coll.find()] == [["_id", "a", "b"], ["_id", "a"], ["_id", "b", "a"]]


def test_no_records_for_a_closed_cluster() -> None:
    cluster = senorita.open_cluster()
    coll = cluster["db"]["c"]
    assert coll.insert_many([]).inserted_ids == []
    cluster.close()
    with pytest.raises(senorita.InvalidOperation, match="closed"):
        coll.insert_many([])


def test_insert_many_edge_cases(coll: senorita.Collection) -> None:
    assert coll.insert_many([]).inserted_ids == []
    assert coll.insert_many({"i": i} for i in range(3)).inserted_ids
    with pytest.raises(ValidationError):
        coll.insert_many({"not": "a list"})  # type: ignore[arg-type]


@pytest.mark.parametrize("bad_id", [None, [1], {"a": 1}, True, float("nan")])
def test_invalid_ids(coll: senorita.Collection, bad_id: Any) -> None:
    with pytest.raises(ValidationError):
        coll.insert_one({"_id": bad_id})


def test_record_must_be_dict(coll: senorita.Collection) -> None:
    with pytest.raises(ValidationError):
        coll.insert_one(["not", "a", "dict"])  # type: ignore[arg-type]


def test_limits_come_from_config() -> None:
    with senorita.open_cluster(config=senorita.Config(max_record_size=100)) as cluster:
        coll = cluster["d"]["c"]
        coll.insert_one({"x": "a" * 10})
        with pytest.raises(senorita.ResourceLimitExceeded):
            coll.insert_one({"x": "a" * 200})


# --- read ---------------------------------------------------------------------------


def test_find_filter_projection_sort_limit(stocked: senorita.Collection) -> None:
    cheap = stocked.find(F.price < 300, projection={"name": 1, "price": 1})
    assert cheap.sort("price").limit(10).to_list() == [
        {"_id": 2, "name": "Mouse", "price": 19.9},
        {"_id": 3, "name": "Desk", "price": 249.0},
    ]


def test_sort_forms(stocked: senorita.Collection) -> None:
    assert names(stocked.find().sort("price", -1)) == ["Laptop", "Desk", "Mouse"]
    assert names(stocked.find(sort=[("stock", senorita.DESC)])) == ["Mouse", "Laptop", "Desk"]
    assert names(stocked.find(sort={"tags": 1, "price": -1})) == ["Desk", "Laptop", "Mouse"]


def test_skip_and_limit(stocked: senorita.Collection) -> None:
    assert names(stocked.find().skip(1)) == ["Mouse", "Desk"]
    assert names(stocked.find(skip=1, limit=1)) == ["Mouse"]
    assert names(stocked.find().sort("price").skip(1).limit(5)) == ["Desk", "Laptop"]
    with pytest.raises(ValidationError):
        stocked.find().limit(-1)


def test_cursor_cannot_change_after_start(stocked: senorita.Collection) -> None:
    cursor = stocked.find()
    next(cursor)
    with pytest.raises(InvalidOperation):
        cursor.limit(1)


def test_cursor_is_a_snapshot(stocked: senorita.Collection) -> None:
    cursor = stocked.find()
    first = next(cursor)
    stocked.insert_one({"_id": 4, "name": "Lamp"})
    stocked.delete_one({"_id": 3})
    assert [first["_id"], *[d["_id"] for d in cursor]] == [1, 2, 3]


def test_to_list_takes_a_length_and_leaves_the_rest(stocked: senorita.Collection) -> None:
    cursor = stocked.find()
    assert [d["_id"] for d in cursor.to_list(2)] == [1, 2]
    assert [d["_id"] for d in cursor.to_list(5)] == [3]
    assert cursor.to_list(1) == []
    assert [d["_id"] for d in stocked.find().to_list()] == [1, 2, 3]
    aggregated = stocked.aggregate([{"$sort": {"_id": -1}}])
    assert [d["_id"] for d in aggregated.to_list(1)] == [3]
    assert [d["_id"] for d in aggregated.to_list()] == [2, 1]
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValidationError):
            stocked.find().to_list(bad)


def test_numbers_beyond_any_collection(coll: senorita.Collection) -> None:
    """They come from clients (``?skip=99999999999999999999``). To skip more records
    than there can be leaves none, and such a limit leaves all."""
    coll.insert_many({"_id": i, "tags": [1, 2]} for i in range(5))
    for huge in (2**60, 2**63 - 1, 2**63, 2**64, 10**5000):
        assert coll.find(skip=huge).to_list() == []
        assert coll.find(skip=huge, limit=huge).to_list() == []
        assert len(coll.find(limit=huge).to_list()) == 5
        assert [d["_id"] for d in coll.find(sort="_id", skip=3, limit=huge)] == [3, 4]
        assert [d["_id"] for d in coll.find(sort="tags", skip=3, limit=huge)] == [3, 4]
        assert len(coll.find().batch_size(huge).to_list(huge)) == 5
        for stages, count in (([], 5), ([{"$unwind": "$tags"}], 10)):
            assert coll.aggregate([*stages, {"$skip": huge}]).to_list() == []
            assert len(coll.aggregate([*stages, {"$limit": huge}]).to_list()) == count
        with pytest.raises(ValidationError):
            coll.find(skip=-huge)
    with pytest.raises(ValidationError):
        coll.find(timeout=10**5000)


def test_batch_size_sets_how_many_records_each_read_fetches(coll: senorita.Collection) -> None:
    coll.insert_many({"_id": i} for i in range(300))
    for size in (1, 7, 1000):
        assert [d["_id"] for d in coll.find().batch_size(size)] == list(range(300))
        found = coll.find({"_id": trusted({"$gte": 100})}).sort("_id", -1).batch_size(size)
        assert [d["_id"] for d in found] == list(range(299, 99, -1))
        assert len(coll.aggregate([{"$match": {}}]).batch_size(size).to_list()) == 300
    cursor = coll.find()
    next(cursor)
    with pytest.raises(InvalidOperation):
        cursor.batch_size(10)
    for bad in (0, -3, False):
        with pytest.raises(ValidationError):
            coll.find().batch_size(bad)


def test_invalid_filter_fails_at_find(stocked: senorita.Collection) -> None:
    with pytest.raises(ValidationError):
        stocked.find({"price": {"$bogus": 1}})


def test_find_one_count_distinct(stocked: senorita.Collection) -> None:
    assert stocked.find_one({"name": "Desk"})["_id"] == 3  # type: ignore[index]
    assert stocked.find_one({"name": "Nope"}) is None
    assert stocked.find_one(sort=("price", -1))["name"] == "Laptop"  # type: ignore[index]
    assert stocked.count() == 3
    assert stocked.count({"tags": "tech"}) == 2
    assert stocked.distinct("tags") == ["home", "tech"]
    assert stocked.distinct("stock", {"stock": trusted({"$gt": 0})}) == [5, 50]


def test_projection_modes(stocked: senorita.Collection) -> None:
    assert stocked.find_one({"_id": 1}, {"name": 1, "_id": 0}) == {"name": "Laptop"}
    assert stocked.find_one({"_id": 1}, ["name"]) == {"_id": 1, "name": "Laptop"}
    assert stocked.find_one({"_id": 3}, {"tags": 0, "stock": 0}) == {
        "_id": 3,
        "name": "Desk",
        "price": 249.0,
    }
    with pytest.raises(ValidationError):
        stocked.find({}, {"name": 1, "price": 0})


def test_a_projection_of_only_the_id(stocked: senorita.Collection) -> None:
    whole = stocked.find_one({"_id": 1})
    assert whole is not None and len(whole) > 2
    for only_id in ({"_id": 1}, {"_id": True}, ["_id"], []):
        assert stocked.find_one({"_id": 1}, only_id) == {"_id": 1}
        assert stocked.find({}, only_id, sort="_id").to_list() == [{"_id": i} for i in (1, 2, 3)]
    assert stocked.find_one({"_id": 1}, {"_id": 0}) == {
        k: v for k, v in whole.items() if k != "_id"
    }
    for everything in (None, {}):
        assert stocked.find_one({"_id": 1}, everything) == whole


def test_nested_projection(coll: senorita.Collection) -> None:
    coll.insert_one({"_id": 1, "a": {"b": 1, "c": 2}, "items": [{"x": 1, "y": 2}, {"x": 3}]})
    assert coll.find_one({}, {"a.b": 1, "items.x": 1}) == {
        "_id": 1,
        "a": {"b": 1},
        "items": [{"x": 1}, {"x": 3}],
    }
    assert coll.find_one({}, {"a.c": 0, "items.y": 0}) == {
        "_id": 1,
        "a": {"b": 1},
        "items": [{"x": 1}, {"x": 3}],
    }


def test_returned_records_are_independent(stocked: senorita.Collection) -> None:
    doc = stocked.find_one({"_id": 1})
    assert doc is not None
    doc["tags"].append("mutated")
    assert stocked.find_one({"_id": 1})["tags"] == ["tech"]  # type: ignore[index]


# --- update -------------------------------------------------------------------------


def test_update_one_and_many(stocked: senorita.Collection) -> None:
    res = stocked.update_one({"name": "Laptop"}, {"$inc": {"stock": -1}, "$set": {"on_sale": True}})
    assert (res.matched_count, res.modified_count, res.upserted_id) == (1, 1, None)
    assert stocked.find_one({"_id": 1}, {"stock": 1, "on_sale": 1}) == {
        "_id": 1,
        "stock": 4,
        "on_sale": True,
    }
    res = stocked.update_many({"tags": "tech"}, {"$set": {"category": "tech"}})
    assert (res.matched_count, res.modified_count) == (2, 2)


def test_noop_update_is_not_counted_as_modified(stocked: senorita.Collection) -> None:
    res = stocked.update_one({"_id": 1}, {"$set": {"stock": 5}})
    assert (res.matched_count, res.modified_count) == (1, 0)


def test_update_with_sort_picks_first(stocked: senorita.Collection) -> None:
    stocked.update_one({}, {"$set": {"cheapest": True}}, sort=("price", 1))
    assert stocked.find_one({"cheapest": True})["name"] == "Mouse"  # type: ignore[index]


def test_upsert(coll: senorita.Collection) -> None:
    spec = {"sku": "A1", "size": trusted({"$eq": "L"})}
    res = coll.update_one(spec, {"$inc": {"qty": 2}}, upsert=True)
    assert res.matched_count == 0 and res.upserted_id is not None
    doc = coll.find_one({"_id": res.upserted_id})
    assert doc is not None and doc["sku"] == "A1" and doc["size"] == "L" and doc["qty"] == 2
    res = coll.update_one({"sku": "A1"}, {"$inc": {"qty": 2}}, upsert=True)
    assert (res.matched_count, res.upserted_id) == (1, None)
    assert coll.count() == 1


def test_which_of_many_records(coll: senorita.Collection) -> None:
    good: list[Any] = [{"_id": n, "email": f"p{n}"} for n in range(5)]
    coll.create_index("email", unique=True)
    coll.insert_one({"_id": 100, "email": "x"})
    for wrong, kind in [
        ({"_id": [1]}, ValidationError),
        ({"_id": 9, "a": {1, 2}}, ValidationError),
        ("text", ValidationError),
        ({"_id": 100}, DuplicateKeyError),
        ({"_id": 9, "email": "x"}, DuplicateKeyError),
    ]:
        for add in (coll.insert_many, coll.add):
            with pytest.raises(kind) as info:
                add([*good[:3], wrong, *good[3:]])
            assert info.value.__notes__ == ["This is about record 3 of 6, counted from 0"]
            with pytest.raises(kind) as info:  # which is clear
                add([wrong])
            assert not hasattr(info.value, "__notes__")
    with pytest.raises(DuplicateKeyError, match="records 1 and 5") as twice:
        coll.insert_many([*good, good[1]])
    assert not hasattr(twice.value, "__notes__")
    assert coll.count() == 1


@pytest.mark.parametrize("indexed", [False, True])
def test_many_records_are_stored_as_one_by_one(cluster: senorita.Cluster, indexed: bool) -> None:
    db = cluster["db"]

    class Fields(dict[str, Any]):  # which Rust leaves to Python
        pass

    records: list[Any] = [{"n": n, "_id": n, "tags": [n % 3, "x"]} for n in range(40)]
    records += [Fields(_id="a", n=1), {"_id": Decimal(50), "n": 10**60}, {"n": (1, 2), "_id": -1}]
    records += [{"_id": n / 2, "n": None} for n in range(101, 140, 2)] + [Fields(_id=b"b")]
    for name in ("one", "many", "own"):
        if indexed:
            db[name].create_index("n", unique=True, name="n")
            db[name].create_index("tags")
            records = [{**record, "n": [k, k]} for k, record in enumerate(records)]
    for record in records:
        assert db["one"].insert_one(record).inserted_id is record["_id"]
    want = db["one"].find().to_list()
    ids = [record["_id"] for record in records]
    assert db["many"].insert_many(iter(records)).inserted_ids == ids
    with cluster.transaction() as txn:
        assert txn["db"]["own"].insert_many(records).inserted_ids == ids
        assert txn["db"]["own"].find().to_list() == want
    for name in ("many", "own"):
        assert db[name].find().to_list() == want
        assert [list(record) for record in db[name].find()] == [list(record) for record in want]
    assert cluster.check(deep=True)["ok"]


def test_all_keys_are_looked_at(cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read of many keys ends early if it takes long, or if there is much."""
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": n, "x": "x" * n} for n in (100, 500)])
    for snapshot in (btree._Snapshot, memory._Snapshot):

        def a_few(self: Any, tree: int, keys: list[bytes], real: Any = snapshot.get_many) -> Any:
            return real(self, tree, keys[:7])

        monkeypatch.setattr(snapshot, "get_many", a_few)
    others = [{"_id": n} for n in range(200, 250)]
    for place in (0, 6, 7, 20, 49):
        for taken in (100, 500):
            records = [*others]
            records[place] = {"_id": taken}
            with pytest.raises(DuplicateKeyError) as info:
                coll.insert_many(records)
            assert info.value.key == taken
            assert info.value.__notes__ == [f"This is about record {place} of 50, counted from 0"]
    assert coll.count() == 2
    with cluster.transaction() as txn:
        mine = txn["db"]["c"]
        mine.insert_one({"_id": 230})
        with pytest.raises(DuplicateKeyError) as info:
            mine.insert_many(others)
        assert info.value.key == 230
        mine.delete_one({"_id": 230})
        mine.delete_one({"_id": 100})
        mine.insert_many([*others, {"_id": 100}, {"_id": 501}])  # around the one with 500
    assert coll.count() == 53


def test_upsert_with_id_and_set_on_insert(coll: senorita.Collection) -> None:
    for _ in range(2):
        coll.update_one(
            {"_id": "u1"}, {"$setOnInsert": {"created": True}, "$inc": {"visits": 1}}, upsert=True
        )
    assert coll.find_one({"_id": "u1"}) == {"_id": "u1", "created": True, "visits": 2}


def test_update_rejects_bad_specs(stocked: senorita.Collection) -> None:
    for spec in ({"name": "x"}, {}, {"$set": {"_id": 9}}, {"$set": {"a": 1}, "$inc": {"a": 1}}):
        with pytest.raises(ValidationError):
            stocked.update_one({"_id": 1}, spec)
    with pytest.raises(ValidationError):
        stocked.update_one(None, {"$set": {"a": 1}})


def test_failed_update_many_changes_nothing(stocked: senorita.Collection) -> None:
    stocked.update_one({"_id": 3}, {"$set": {"stock": "zero"}})
    with pytest.raises(ValidationError):
        stocked.update_many({}, {"$inc": {"stock": 1}})  # fails on _id 3, after 1 and 2
    assert [d["stock"] for d in stocked.find()] == [5, 50, "zero"]


def test_replace_one(stocked: senorita.Collection) -> None:
    res = stocked.replace_one({"_id": 3}, {"name": "Standing desk", "price": 499.0})
    assert res.modified_count == 1
    assert stocked.find_one({"_id": 3}) == {"_id": 3, "name": "Standing desk", "price": 499.0}
    with pytest.raises(ValidationError):
        stocked.replace_one({"_id": 3}, {"_id": 99, "name": "x"})
    with pytest.raises(ValidationError):
        stocked.replace_one({"_id": 3}, {"$set": {"name": "x"}})
    res = stocked.replace_one({"_id": 7}, {"name": "Chair"}, upsert=True)
    assert res.upserted_id == 7


def test_find_one_and_update(stocked: senorita.Collection) -> None:
    before = stocked.find_one_and_update({"_id": 2}, {"$inc": {"stock": -10}})
    assert before is not None and before["stock"] == 50
    after = stocked.find_one_and_update(
        {"_id": 2},
        {"$inc": {"stock": -10}},
        projection={"stock": 1},
        return_document=ReturnDocument.AFTER,
    )
    assert after == {"_id": 2, "stock": 30}
    assert stocked.find_one_and_update({"_id": 99}, {"$set": {"a": 1}}) is None
    created = stocked.find_one_and_update(
        {"_id": 99}, {"$set": {"a": 1}}, upsert=True, return_document=ReturnDocument.AFTER
    )
    assert created == {"_id": 99, "a": 1}


def test_replace_one_takes_the_first_match_of_a_sort(stocked: senorita.Collection) -> None:
    res = stocked.replace_one({"tags": "tech"}, {"name": "Cheap"}, sort=("price", 1))
    assert (res.matched_count, res.modified_count) == (1, 1)
    assert stocked.find_one({"_id": 2}) == {"_id": 2, "name": "Cheap"}
    stocked.replace_one({}, {"name": "Dear"}, sort=("price", -1))
    assert stocked.find_one({"_id": 1}) == {"_id": 1, "name": "Dear"}


def test_find_one_and_replace(stocked: senorita.Collection) -> None:
    before = stocked.find_one_and_replace({"_id": 3}, {"name": "Standing desk", "price": 499.0})
    assert before is not None and before["name"] == "Desk"
    assert stocked.find_one({"_id": 3}) == {"_id": 3, "name": "Standing desk", "price": 499.0}
    after = stocked.find_one_and_replace(
        {"tags": "tech"},
        {"name": "Cheap", "price": 1.0},
        sort=("price", 1),
        projection={"name": 1},
        return_document=ReturnDocument.AFTER,
    )
    assert after == {"_id": 2, "name": "Cheap"}
    assert stocked.find_one_and_replace({"_id": 99}, {"name": "x"}) is None
    assert stocked.count() == 3
    created = stocked.find_one_and_replace(
        {"_id": 99}, {"name": "Lamp"}, upsert=True, return_document=ReturnDocument.AFTER
    )
    assert created == {"_id": 99, "name": "Lamp"}
    for bad in ({"_id": 1, "name": "x"}, {"$set": {"name": "x"}}):
        with pytest.raises(ValidationError):
            stocked.find_one_and_replace({"_id": 3}, bad)
    assert stocked.find_one({"_id": 3}) == {"_id": 3, "name": "Standing desk", "price": 499.0}


def test_find_one_takes_skip_and_hint(stocked: senorita.Collection) -> None:
    stocked.create_index("price")
    assert stocked.find_one({}, sort=("price", 1), skip=1)["name"] == "Desk"  # type: ignore[index]
    assert stocked.find_one({}, sort=("price", 1), skip=3) is None
    found = stocked.find_one({"price": trusted({"$gt": 100})}, hint="price_1")
    assert found is not None and found["name"] == "Desk"
    assert stocked.find_one({"_id": 1}, hint="$natural")["name"] == "Laptop"  # type: ignore[index]
    assert stocked.find_one({"_id": 1}, skip=1) is None
    with pytest.raises(ValidationError):
        stocked.find_one({}, skip=-1)


# --- delete -------------------------------------------------------------------------


def test_delete(stocked: senorita.Collection) -> None:
    assert stocked.delete_one({"tags": "tech"}).deleted_count == 1
    assert stocked.find_one({"_id": 1}) is None
    assert stocked.delete_many(F.price > 0).deleted_count == 2
    assert stocked.count() == 0
    assert stocked.delete_many({}).deleted_count == 0


def test_delete_requires_filter(stocked: senorita.Collection) -> None:
    with pytest.raises(ValidationError):
        stocked.delete_many(None)


def test_find_one_and_delete(stocked: senorita.Collection) -> None:
    gone = stocked.find_one_and_delete({}, sort=("price", -1), projection={"name": 1})
    assert gone == {"_id": 1, "name": "Laptop"}
    assert stocked.count() == 2
    assert stocked.find_one_and_delete({"_id": 1}) is None


def test_point_lookups_by_id(stocked: senorita.Collection) -> None:
    assert names(stocked.find({"_id": trusted({"$in": [3, 1, 42]})})) == ["Laptop", "Desk"]
    assert stocked.find_one({"_id": 2.0})["name"] == "Mouse"  # type: ignore[index]
    assert stocked.find_one({"_id": senorita.literal(2), "stock": 0}) is None
