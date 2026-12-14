"""Secondary indexes: definitions, maintenance and uniqueness (both engines)."""

from __future__ import annotations

import random
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import ASC, DESC
from senorita.client import _catalog, _indexes
from senorita.codec import decode_record

from .conftest import DISK_CONFIG


def entries(coll: senorita.Collection, name: str) -> tuple[set[tuple[bytes, bytes]], set[Any]]:
    """(stored index entries, entries recomputed from the records)."""
    snap = coll.database.cluster._snapshot()
    meta = coll._meta(snap)
    assert meta is not None
    spec = next(s for s in _indexes.specs_of(meta) if s.name == name)
    stored = set(snap.scan(spec.tree))
    expected = set()
    for pk, raw in snap.scan(int(meta["tree"])):
        keys, _ = _indexes.index_keys(spec, decode_record(raw), pk)
        expected |= {(k, pk) for k in keys}
    return stored, expected


def assert_consistent(coll: senorita.Collection) -> None:
    for index in coll.list_indexes()[1:]:
        stored, expected = entries(coll, index["name"])
        assert stored == expected, index["name"]


# --- definitions ------------------------------------------------------------------


def test_create_list_drop(coll: senorita.Collection) -> None:
    assert coll.create_index("name") == "name_1"
    assert coll.create_index([("tags", ASC), ("price", DESC)]) == "tags_1_price_-1"
    assert coll.create_index({"sku": 1}, unique=True, name="by_sku") == "by_sku"
    assert coll.create_index("_id") == "_id_"
    assert [i["name"] for i in coll.list_indexes()] == [
        "_id_",
        "name_1",
        "tags_1_price_-1",
        "by_sku",
    ]
    assert coll.list_indexes()[3] == {
        "name": "by_sku",
        "key": [("sku", 1)],
        "unique": True,
        "multikey": False,
    }
    coll.drop_index("name_1")
    assert "name_1" not in [i["name"] for i in coll.list_indexes()]
    coll.drop_indexes()
    assert [i["name"] for i in coll.list_indexes()] == ["_id_"]


def test_create_is_idempotent_and_conflicts_are_errors(coll: senorita.Collection) -> None:
    coll.create_index("a")
    assert coll.create_index("a") == "a_1"
    with pytest.raises(senorita.AlreadyExistsError, match="other keys"):
        coll.create_index("b", name="a_1")
    with pytest.raises(senorita.AlreadyExistsError, match="already has these keys"):
        coll.create_index("a", name="another")
    with pytest.raises(senorita.AlreadyExistsError):
        coll.create_index("a", unique=True)  # same name, different options


@pytest.mark.parametrize("keys", [[], "", [("a", 2)], [("a", 1), ("a", -1)], 5, [("$bad", 1)]])
def test_invalid_specs(coll: senorita.Collection, keys: Any) -> None:
    with pytest.raises(senorita.ValidationError):
        coll.create_index(keys)


def test_drop_errors(coll: senorita.Collection) -> None:
    with pytest.raises(senorita.ValidationError):
        coll.drop_index("_id_")
    with pytest.raises(senorita.NotFound):
        coll.drop_index("nope")


# --- maintenance ------------------------------------------------------------------


def test_entries_follow_every_write(coll: senorita.Collection) -> None:
    coll.create_index("n")
    coll.create_index([("tags", ASC), ("n", DESC)])
    coll.create_index("addr.city")
    coll.insert_many(
        [
            {"_id": i, "n": i % 4, "tags": ["x", "y"][: i % 3], "addr": {"city": f"c{i % 2}"}}
            for i in range(30)
        ]
    )
    assert_consistent(coll)
    coll.update_many({"n": 1}, {"$set": {"n": 9}, "$push": {"tags": "z"}})
    coll.replace_one({"_id": 3}, {"n": 100})
    coll.update_one({"_id": 999}, {"$set": {"n": 5}}, upsert=True)
    coll.delete_many({"n": 0})
    coll.find_one_and_update({"_id": 2}, {"$unset": {"addr": ""}})
    assert_consistent(coll)
    coll.truncate()
    assert_consistent(coll)
    assert entries(coll, "n_1")[0] == set()


def test_missing_fields_are_indexed_as_null(coll: senorita.Collection) -> None:
    coll.create_index("maybe")
    coll.insert_many([{"_id": 1}, {"_id": 2, "maybe": None}, {"_id": 3, "maybe": 1}])
    stored, _ = entries(coll, "maybe_1")
    assert len(stored) == 3


def test_multikey_indexes_each_element(coll: senorita.Collection) -> None:
    coll.create_index("tags")
    coll.insert_one({"_id": 1, "tags": ["a", "b", "a"]})
    assert len(entries(coll, "tags_1")[0]) == 2  # duplicates within a record collapse
    coll.insert_one({"_id": 2, "tags": []})
    coll.insert_one({"_id": 3, "items": [{"sku": "p"}, {"sku": "q"}]})
    assert next(i for i in coll.list_indexes() if i["name"] == "tags_1")["multikey"]
    assert_consistent(coll)


def test_parallel_arrays_are_rejected_atomically(coll: senorita.Collection) -> None:
    coll.create_index([("a", 1), ("b", 1)])
    coll.insert_one({"_id": 1, "a": [1, 2], "b": 3})  # one array: fine
    with pytest.raises(senorita.ValidationError, match="parallel arrays"):
        coll.insert_many([{"_id": 2}, {"_id": 3, "a": [1], "b": [2]}])
    assert coll.count() == 1
    with pytest.raises(senorita.ValidationError, match="parallel arrays"):
        coll.update_one({"_id": 1}, {"$set": {"b": [4, 5]}})
    assert coll.find_one({"_id": 1})["b"] == 3  # type: ignore[index]


def test_descending_index_stores_entries_in_reverse_order(coll: senorita.Collection) -> None:
    coll.create_index([("score", DESC)])
    coll.insert_many([{"_id": i, "score": s} for i, s in enumerate([5, 1, 9, 3, 7])])
    snap = coll.database.cluster._snapshot()
    spec = _indexes.specs_of(coll._meta(snap))[0]
    pks = [value for _, value in snap.scan(spec.tree)]
    by_pk = {
        pk: decode_record(raw)["score"]
        for pk, raw in snap.scan(int(coll._meta(snap)["tree"]))  # type: ignore[index]
    }
    assert [by_pk[pk] for pk in pks] == [9, 7, 5, 3, 1]


# --- unique indexes ---------------------------------------------------------------


def test_unique_index_rejects_duplicates(coll: senorita.Collection) -> None:
    coll.create_index("email", unique=True)
    coll.insert_one({"_id": 1, "email": "a@x"})
    with pytest.raises(senorita.DuplicateKeyError, match="email_1") as info:
        coll.insert_one({"_id": 2, "email": "a@x"})
    assert info.value.key == {"email": "a@x"}
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_many([{"_id": 3, "email": "b@x"}, {"_id": 4, "email": "b@x"}])
    assert coll.count() == 1  # the failed batch inserted nothing

    coll.insert_one({"_id": 5, "email": "c@x"})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_one({"_id": 5}, {"$set": {"email": "a@x"}})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.replace_one({"_id": 5}, {"email": "a@x"})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_one({"_id": 9}, {"$set": {"email": "a@x"}}, upsert=True)
    coll.update_one({"_id": 1}, {"$set": {"email": "a@x", "other": 1}})  # keeps its own key
    coll.delete_one({"_id": 1})
    coll.insert_one({"_id": 6, "email": "a@x"})  # freed by the delete
    assert_consistent(coll)


def test_a_unique_key_can_move_between_records(coll: senorita.Collection) -> None:
    coll.create_index("email", unique=True)
    coll.insert_many([{"_id": 1, "email": "a"}, {"_id": 2, "email": "b"}])
    coll.update_one({"_id": 1}, {"$set": {"email": "c"}})  # frees "a"
    coll.update_one({"_id": 2}, {"$set": {"email": "a"}})
    assert coll.find_one({"email": "a"})["_id"] == 2  # type: ignore[index]
    assert_consistent(coll)


def test_uniqueness_is_checked_in_record_order_within_a_batch(
    coll: senorita.Collection,
) -> None:
    coll.create_index("email", unique=True)
    coll.insert_many([{"_id": 1, "email": "a"}, {"_id": 2, "email": "b"}])
    # One batch: _id 1 takes "b" while _id 2 still holds it -> rejected whole.
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_many({}, {"$set": {"email": "b"}})
    assert {d["email"] for d in coll.find()} == {"a", "b"}
    assert_consistent(coll)


def test_unique_compound_and_missing_fields(coll: senorita.Collection) -> None:
    coll.create_index([("a", 1), ("b", 1)], unique=True)
    coll.insert_many([{"a": 1, "b": 1}, {"a": 1, "b": 2}, {"a": 2, "b": 1}])
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_one({"a": 1, "b": 1})
    coll.insert_one({"a": 3})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_one({"a": 3, "b": None})  # missing and null are the same key


def test_unique_multikey(coll: senorita.Collection) -> None:
    coll.create_index("codes", unique=True)
    coll.insert_one({"_id": 1, "codes": ["a", "b", "a"]})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_one({"_id": 2, "codes": ["c", "b"]})


# --- building over existing data ----------------------------------------------------


def test_build_over_existing_records_in_chunks(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "n": i % 7, "tags": [i, i + 1]} for i in range(1200)])
    coll.create_index("n")
    coll.create_index("tags")
    assert_consistent(coll)
    assert next(i for i in coll.list_indexes() if i["name"] == "tags_1")["multikey"]


def test_failed_build_leaves_nothing_behind(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "email": f"u{i % 600}"} for i in range(1200)])
    with pytest.raises(senorita.DuplicateKeyError):
        coll.create_index("email", unique=True)  # duplicates appear in the second chunk
    assert [i["name"] for i in coll.list_indexes()] == ["_id_"]
    coll.delete_many({"_id": {"$gte": 600}})
    coll.create_index("email", unique=True)
    assert_consistent(coll)


# Ctrl-C reaches only the main thread; through the async API the build runs in
# a pool thread, and asyncio lets a KeyboardInterrupt escape its event loop.
@pytest.mark.sync_only
def test_interrupted_build_is_cleaned_up(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll.insert_many([{"n": i} for i in range(10)])

    def boom(*_: Any) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(senorita.Collection, "_build_index", boom)
    with pytest.raises(KeyboardInterrupt):
        coll.create_index("n")
    assert [i["name"] for i in coll.list_indexes()] == ["_id_"]


def test_crash_during_build_is_cleaned_up_on_open(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with senorita.open(path, create=True, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"n": i} for i in range(10)])
        coll.create_index("n")
        # Pretend the process died while building a second index.
        snap = cluster._snapshot()
        meta = coll._meta(snap)
        assert meta is not None
        batch = senorita.storage.WriteBatch()
        half = _indexes.IndexSpec(
            "half", (("x", 1),), False, _catalog.allocate_tree(snap, batch), "building"
        )
        batch.put(half.tree, b"stale", b"entry")
        _catalog.put_coll(batch, "db", "c", {**meta, "indexes": [*meta["indexes"], half.to_meta()]})
        cluster._engine.commit(batch, snap.ts)
    with senorita.open(path, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["c"]
        assert [i["name"] for i in coll.list_indexes()] == ["_id_", "n_1"]
        assert list(cluster._snapshot().scan(half.tree)) == []
        assert_consistent(coll)


# --- lifecycle --------------------------------------------------------------------


def test_indexes_survive_rename_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with senorita.open(path, create=True, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["old"]
        coll.create_index("email", unique=True)
        coll.insert_one({"email": "a"})
        coll = coll.rename("new")
    with senorita.open(path, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["new"]
        assert [i["name"] for i in coll.list_indexes()] == ["_id_", "email_1"]
        with pytest.raises(senorita.DuplicateKeyError):
            coll.insert_one({"email": "a"})


def test_dropping_frees_index_trees(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("n")
    coll.insert_many([{"n": i} for i in range(50)])
    tree = _indexes.specs_of(coll._meta(cluster._snapshot()))[0].tree
    assert cluster._snapshot().count(tree) == 50
    cluster["db"].drop_collection("c")
    assert cluster._snapshot().count(tree) == 0
    coll2 = cluster["db2"]["c"]
    coll2.create_index("n")
    coll2.insert_one({"n": 1})
    tree2 = _indexes.specs_of(coll2._meta(cluster._snapshot()))[0].tree
    cluster.drop_database("db2")
    assert cluster._snapshot().count(tree2) == 0


# --- randomized invariant -----------------------------------------------------------


@pytest.mark.parametrize("seed", range(4))
def test_random_writes_keep_indexes_exact(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["r"]
    coll.create_index("a")
    coll.create_index([("b", DESC), ("a", ASC)])
    coll.create_index("u", unique=True)
    coll.create_index("arr")

    def record() -> dict[str, Any]:
        doc: dict[str, Any] = {"a": rng.randint(0, 5)}
        if rng.random() < 0.7:
            doc["b"] = rng.choice(["x", "y", None, 3])
        if rng.random() < 0.5:
            doc["u"] = rng.randint(0, 40)
        if rng.random() < 0.5:
            doc["arr"] = [rng.randint(0, 3) for _ in range(rng.randint(0, 3))]
        return doc

    for _ in range(120):
        op = rng.randint(0, 5)
        try:
            if op == 0:
                coll.insert_many([record() for _ in range(rng.randint(1, 4))])
            elif op == 1:
                coll.update_many({"a": rng.randint(0, 5)}, {"$set": record()})
            elif op == 2:
                coll.replace_one({"a": rng.randint(0, 5)}, record())
            elif op == 3:
                coll.delete_many({"a": rng.randint(0, 5)})
            elif op == 4:
                coll.update_one({"_id": rng.randint(0, 9)}, {"$inc": {"a": 1}}, upsert=True)
            else:
                coll.find_one_and_update({"b": "x"}, {"$push": {"arr": rng.randint(0, 3)}})
        except senorita.DuplicateKeyError:
            pass  # the whole batch was rejected; indexes must still be exact
        assert_consistent(coll)
