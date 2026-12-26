"""Secondary indexes: definitions, maintenance and uniqueness (both engines)."""

from __future__ import annotations

import datetime as dt
import io
import math
import random
import threading
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import ASC, DESC, F, trusted
from senorita._client import _catalog, _indexes, _texts, collection
from senorita._client.transaction import AutoCommit
from senorita._codec import decode_record, encode_record
from senorita._keys import encode_key, tuple_key
from senorita.storage import WriteBatch

from ._clusters import unhurried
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
        keys = _indexes.index_keys(spec, decode_record(raw), pk)[0]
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


def texts_of(coll: senorita.Collection, name: str) -> set[str]:
    """The fields of an index that have held a text, as far as a query knows."""
    [spec] = [spec for spec in coll._specs() if spec.name == name]
    fields = {field for field, _ in spec.fields}
    with coll.database.cluster._snapshot() as view:
        return fields - {field for _, field in _texts.only_lists(view, [spec], fields)}


def test_an_index_notes_which_fields_held_a_text(coll: senorita.Collection) -> None:
    name = coll.create_index([("kind", ASC), ("tags", ASC)])
    coll.insert_many(
        [{"_id": 1, "kind": 1, "tags": ["a", "b"]}, {"_id": 2, "tags": []}, {"_id": 3}]
    )
    coll.update_many(
        {}, {"$set": {"other": "text", "kind": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)}}
    )
    assert texts_of(coll, name) == set()
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_many([{"_id": 4, "kind": "text"}, {"_id": 1}])
    assert texts_of(coll, name) == set()  # nothing was stored
    coll.insert_one({"_id": 4, "kind": "text"})
    assert texts_of(coll, name) == {"kind"}
    coll.update_one({"_id": 1}, {"$set": {"kind": 1, "tags": {"a": 1}}})
    assert texts_of(coll, name) == {"kind", "tags"}
    coll.delete_one({"_id": 1})
    assert texts_of(coll, name) == {"kind", "tags"}  # what it held once, it may hold again
    coll.create_index("tags")  # one built from the records there are
    assert texts_of(coll, "tags_1") == set()
    coll.create_index("kind")
    assert texts_of(coll, "kind_1") == {"kind"}
    assert coll.database.cluster.check(deep=True)["ok"]


def notes(cluster: senorita.Cluster) -> list[tuple[int, str]]:
    lo = tuple_key("texts")
    with cluster._snapshot() as view:
        found = [
            decode_record(raw) for _, raw in view.scan(_catalog.CATALOG_TREE, lo, lo + b"\xff")
        ]
    return sorted((note["tree"], note["field"]) for note in found)


def test_two_transactions_can_store_the_first_text(cluster: senorita.Cluster) -> None:
    coll = cluster["app"]["posts"]
    coll.create_index("tags")
    coll.insert_one({"_id": 1, "tags": ["ab"]})
    query = "tags", {"$contains": "a"}
    find = {query[0]: senorita.trusted(query[1])}
    assert coll.find(find).explain().winning_index == "tags_1"
    one, two = cluster.transaction(), cluster.transaction()
    before = cluster.transaction()
    one["app"]["posts"].insert_one({"_id": 2, "tags": "a one"})
    two["app"]["posts"].insert_one({"_id": 3, "tags": "a two"})
    # Each sees its own text, and nobody else does.
    assert [d["_id"] for d in one["app"]["posts"].find(find)] == [2]
    assert [d["_id"] for d in two["app"]["posts"].find(find)] == [3]
    assert coll.count(find) == 0
    assert coll.find(find).explain().winning_index == "tags_1"
    one["app"]["posts"].insert_one({"_id": 4, "tags": "a one more"})
    one.commit()
    assert sorted(d["_id"] for d in coll.find(find)) == [2, 4]
    two.commit()
    assert sorted(d["_id"] for d in coll.find(find)) == [2, 3, 4]
    assert coll.find(find).explain().winning_index is None
    # An older snapshot still has no text, and its index knows every answer.
    assert before["app"]["posts"].count(find) == 0
    assert before["app"]["posts"].find(find).explain().winning_index == "tags_1"
    before.rollback()
    [(tree, _), _] = notes(cluster)
    assert notes(cluster) == [(tree, "tags")] * 2  # one from each, and one is enough
    # From now on, nobody looks for it, and nobody leaves another one.
    for number in range(10, 14):
        coll.insert_one({"_id": number, "tags": "text"})
    with cluster.transaction() as txn:
        txn["app"]["posts"].insert_one({"tags": "text"})
    assert len(notes(cluster)) == 2
    assert cluster.check(deep=True)["ok"]


def test_a_note_goes_with_its_index(cluster: senorita.Cluster) -> None:
    coll = cluster["app"]["posts"]
    for name in ("a", "b", "c"):
        coll.create_index(name)
    coll.insert_one({"a": "text", "b": "text", "c": "text"})
    assert [field for _, field in notes(cluster)] == ["a", "b", "c"]
    coll.drop_index("a_1")
    assert [field for _, field in notes(cluster)] == ["b", "c"]
    old = dict(notes(cluster))
    coll._rebuild_index("b_1")
    new = dict(notes(cluster))
    assert sorted(new.values()) == ["b", "c"]
    assert len(old.keys() & new.keys()) == 1  # the index has a new tree
    coll.rename("articles")
    assert dict(notes(cluster)) == new
    other = cluster["app"]["other"]
    other.create_index("a")
    other.insert_one({"a": "text"})
    cluster["app"].drop_collection("articles")
    assert [field for _, field in notes(cluster)] == ["a"]
    cluster.drop_database("app")
    assert notes(cluster) == []


def test_an_index_without_the_note_may_have_held_texts(coll: senorita.Collection) -> None:
    coll.create_index("tags")
    coll.insert_one({"_id": 1, "tags": ["a"]})

    def without(view: Any, batch: Any) -> None:  # as clusters before 1.0 have it
        meta = _catalog.get_coll(view, coll.database.name, coll.name)
        assert meta is not None
        for index in meta["indexes"]:
            del index["texts"]
        _catalog.put_coll(batch, coll.database.name, coll.name, meta)

    coll.database.cluster._auto._write(without)
    assert texts_of(coll, "tags_1") == {"tags"}
    assert coll.find(t"'a' in tags").explain().winning_index is None
    assert coll.count(t"'a' in tags") == 1


def test_a_tuple_is_indexed_as_the_list_that_is_stored(coll: senorita.Collection) -> None:
    coll.create_index("tags")
    coll.create_index("items.sku")
    coll.insert_one({"_id": 1, "tags": ("a", "b"), "items": ({"sku": 1}, {"sku": 2})})
    coll.replace_one({"_id": 2}, {"tags": ("a",), "items": [{"sku": (2, 3)}]}, upsert=True)
    coll.update_one({"_id": 2}, {"$set": {"tags": ("b", "c")}})
    for condition, ids in [
        ({"tags": "a"}, [1]),
        ({"tags": "b"}, [1, 2]),
        ({"items.sku": 2}, [1, 2]),
        ({"items.sku": 3}, [2]),
    ]:
        assert [d["_id"] for d in coll.find(condition, sort="_id")] == ids
        assert coll.find(condition).explain().plan == "IXSCAN"
    assert_consistent(coll)
    assert coll.database.cluster.check(deep=True)["ok"]


values = st.recursive(
    st.none() | st.booleans() | st.integers(-3, 3) | st.sampled_from(["", "a", b"a", 0.5]),
    lambda inner: (
        st.lists(inner, max_size=3)
        | st.lists(inner, max_size=3).map(tuple)
        | st.dictionaries(st.sampled_from("ab"), inner, max_size=2)
    ),
    max_leaves=6,
)


@given(
    st.dictionaries(st.sampled_from("ab"), values, max_size=2),
    st.sampled_from(["a", "b", "a.b", "a.0", "a.0.b"]),
)
def test_a_record_is_indexed_as_it_is_stored(record: dict[str, Any], path: str) -> None:
    spec = _indexes.IndexSpec(name="x", fields=((path, 1),), unique=False, tree=5)
    stored = decode_record(encode_record(record))
    assert _indexes.index_keys(spec, record, b"k") == _indexes.index_keys(spec, stored, b"k")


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


def test_a_unique_value_is_free_again_within_a_batch(coll: senorita.Collection) -> None:
    coll.create_index("place", unique=True)
    coll.insert_many([{"_id": n, "place": n} for n in range(1, 6)])
    # Each one gets the place that the one before it has just left.
    assert coll.update_many({}, {"$inc": {"place": -1}}).modified_count == 5
    with pytest.raises(senorita.DuplicateKeyError):  # the second one is still there
        coll.update_many({}, {"$inc": {"place": 1}})
    assert [record["place"] for record in coll.find(sort="_id")] == [0, 1, 2, 3, 4]
    assert_consistent(coll)


#: What a record without an e-mail address can look like.
WITHOUT: list[dict[str, Any]] = [{}, {"email": None}, {"email": []}, {"email": ()}]


@pytest.mark.parametrize("direction", [ASC, DESC])
@pytest.mark.parametrize("before", [True, False], ids=["index first", "records first"])
def test_only_values_that_are_there_have_to_differ(
    coll: senorita.Collection, direction: int, before: bool
) -> None:
    def index() -> None:
        name = coll.create_index([("email", direction)], unique=True)
        assert name == f"email_{direction}"

    if before:
        index()
    coll.insert_many([{"_id": n, **record} for n, record in enumerate(WITHOUT * 2)])
    coll.insert_many([{"_id": 10, "email": "a@x"}, {"_id": 11, "email": ""}])
    if not before:
        index()
    assert_consistent(coll)
    for taken in ("a@x", ""):  # an empty text is a value
        with pytest.raises(senorita.DuplicateKeyError):
            coll.insert_one({"_id": 12, "email": taken})
        with pytest.raises(senorita.DuplicateKeyError):
            coll.update_one({"_id": 0}, {"$set": {"email": taken}})
    nobody = coll.find({"email": None})
    assert nobody.explain().winning_index == f"email_{direction}"
    assert [d["_id"] for d in nobody] == [0, 1, 4, 5]

    # A record gets a value, loses it, and another one takes it.
    coll.update_one({"_id": 0}, {"$set": {"email": "b@x"}})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_one({"_id": 1}, {"$set": {"email": "b@x"}})
    coll.update_one({"_id": 0}, {"$unset": {"email": ""}})
    coll.update_one({"_id": 1}, {"$set": {"email": "b@x"}})
    coll.replace_one({"_id": 2}, {"name": "Ravi"})
    coll.update_one({"_id": 20}, {"$set": {"name": "Meera"}}, upsert=True)
    coll.delete_one({"_id": 4})
    assert_consistent(coll)
    coll.update_many({}, {"$set": {"email": None}})  # all of them, and nobody is in the way
    assert coll.count({"email": None}) == coll.count() == 10
    assert_consistent(coll)
    assert coll.database.cluster.check(deep=True)["ok"]


def test_a_unique_index_on_several_fields(coll: senorita.Collection) -> None:
    """Records collide only if every field has a value, and all are the same."""
    coll.create_index([("user", ASC), ("day", DESC)], unique=True)
    full = {"user": 1, "day": 1}
    coll.insert_many([full, {"user": 1, "day": 2}, {"user": 2, "day": 1}])
    with pytest.raises(senorita.DuplicateKeyError) as caught:
        coll.insert_one(dict(full))
    assert caught.value.key == full
    for some in ({"user": 1}, {"user": 1, "day": None}, {"day": 1}, {"user": [], "day": 1}, {}):
        coll.insert_many([dict(some), dict(some)])
    assert coll.count({"user": 1, "day": None}) == 4
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_many({"user": 1, "day": None}, {"$set": {"day": 3}})
    assert_consistent(coll)


def test_unique_multikey(coll: senorita.Collection) -> None:
    coll.create_index("codes", unique=True)
    coll.insert_one({"_id": 1, "codes": ["a", "b", "a", None]})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.insert_one({"_id": 2, "codes": ["c", "b"]})
    coll.insert_one({"_id": 2, "codes": ["c", None, []]})  # what is no value cannot collide
    coll.insert_one({"_id": 3, "codes": [None, []]})
    with pytest.raises(senorita.DuplicateKeyError):
        coll.update_one({"_id": 3}, {"$push": {"codes": "a"}})
    assert_consistent(coll)


_one = st.sampled_from([None, False, 0, 1, 1.0, math.nan, "", "a", b"", {}, {"a": None}])
_array = st.lists(_one | st.just([]), max_size=3)
_pair = st.tuples(_one, _one) | st.tuples(_array, _one) | st.tuples(_one, _array)
_direction = st.sampled_from([1, -1])


@given(_pair, _pair, _direction, _direction)
def test_the_keys_of_a_unique_index(
    one: tuple[Any, Any], two: tuple[Any, Any], first: int, second: int
) -> None:
    """Two records collide exactly if, in every field, they share a value that is there."""

    def values(field: Any) -> list[Any]:
        return field if isinstance(field, list) and field else [field]

    def there(field: Any) -> set[bytes]:
        return {encode_key(v) for v in values(field) if v is not None and v != []}

    spec = _indexes.IndexSpec(name="x", fields=(("a", first), ("b", second)), unique=True, tree=5)
    keys = [
        _indexes.index_keys(spec, {"a": record[0], "b": record[1]}, encode_key(pk))[0]
        for pk, record in enumerate((one, two))
    ]
    collide = all(there(a) & there(b) for a, b in zip(one, two, strict=True))
    assert bool(keys[0] & keys[1]) == collide
    combinations = math.prod(len({encode_key(v) for v in values(field)}) for field in one)
    assert len(keys[0]) == combinations, "each one can be found"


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
    coll.delete_many(F._id >= 600)
    coll.create_index("email", unique=True)
    assert_consistent(coll)


@pytest.fixture
def between(monkeypatch: pytest.MonkeyPatch) -> Any:
    """``between(name, action)``: after the first part of a build called ``name``, somebody
    else does ``action``. The parts have one record each."""

    def setup(name: str, action: Any) -> None:
        real, done = AutoCommit._write, []

        def write(self: AutoCommit, op: Any, sync: bool | None = None) -> Any:
            result = real(self, op, sync)
            if op.__name__ == name and not done:
                done.append(True)
                action()
            return result

        monkeypatch.setattr(AutoCommit, "_write", write)
        monkeypatch.setattr(collection, "_BUILD_CHUNK", 1)

    return setup


@pytest.mark.sync_only
@pytest.mark.parametrize("change", ["delete", "another value", "a record that comes"])
def test_equal_records_while_a_unique_index_is_built(
    coll: senorita.Collection, between: Any, change: str
) -> None:
    """The index has the entry of the first one already. It keeps it when the second one
    goes."""
    coll.insert_many([{"_id": i, "email": email} for i, email in enumerate("aabc")])

    def action() -> None:
        if change == "delete":
            coll.delete_one({"_id": 1})
        elif change == "another value":
            coll.update_one({"_id": 1}, {"$set": {"email": "d"}})
        else:
            with pytest.raises(senorita.DuplicateKeyError):
                coll.insert_one({"_id": 9, "email": "a"})
            coll.delete_one({"_id": 1})

    between("chunk", action)
    coll.create_index("email", unique=True)
    assert_consistent(coll)
    assert coll.find({"email": "a"}).to_list() == [{"_id": 0, "email": "a"}]


@pytest.mark.sync_only
def test_a_delete_and_a_build_at_the_same_moment(coll: senorita.Collection) -> None:
    """The delete does not see the entry that the build is just writing."""
    coll.insert_many([{"_id": i, "email": email} for i, email in enumerate("ab")])
    real, done = AutoCommit._attempt, []
    built: Any = None

    def attempt(self: AutoCommit, op: Any, sync: bool | None) -> Any:
        if op.__name__ != "chunk" or done:
            return real(self, op, sync)
        done.append(True)

        def slow(view: Any, batch: Any) -> Any:
            nonlocal built
            found = coll._layout(view)
            assert found is not None
            writer = coll._index_writer(view, batch, found)
            batch.delete(found.tree, encode_key(0))
            writer.change(encode_key(0), encode_record({"_id": 0, "email": "a"}), None)
            _, built = real(self, op, sync)  # the build goes on, before the delete is committed

        with pytest.raises(senorita.WriteConflict):
            real(self, slow, None)
        coll.delete_one({"_id": 0})
        return encode_key(1), built

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(AutoCommit, "_attempt", attempt)
        coll.create_index("email", unique=True)
    assert_consistent(coll)


@pytest.mark.sync_only
@pytest.mark.parametrize("indexed", [False, True], ids=["the first one", "another one"])
@pytest.mark.parametrize(
    "write",
    [
        lambda c: c.insert_one({"_id": 9, "a": 9}),
        lambda c: c.insert_many([{"_id": 8}, {"_id": 9, "a": 9}]),
        lambda c: c.update_one({"_id": 1}, {"$set": {"a": 7}}),
        lambda c: c.update_many({}, {"$inc": {"a": 1}}),
        lambda c: c.replace_one({"_id": 1}, {"a": 7}),
        lambda c: c.delete_one({"_id": 1}),
    ],
    ids=["one", "many", "$set", "$inc", "replace", "delete"],
)
def test_a_write_and_a_new_index_at_the_same_moment(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch, write: Any, indexed: bool
) -> None:
    """The write began before there was the index, and must not go past it."""
    coll.insert_many([{"_id": i, "a": i, "b": i} for i in range(3)])
    if indexed:
        coll.create_index("b")
    real, done = senorita.Collection._index_writer, []

    def index_writer(self: senorita.Collection, *args: Any) -> Any:
        if not done:
            done.append(True)
            coll.create_index("a")
        return real(self, *args)

    monkeypatch.setattr(senorita.Collection, "_index_writer", index_writer)
    write(coll)
    assert done
    assert_consistent(coll)


@pytest.mark.sync_only
def test_a_failed_build_leaves_the_index_of_somebody_else(
    coll: senorita.Collection, between: Any
) -> None:
    coll.insert_many([{"_id": i, "a": i} for i in range(3)])

    def action() -> None:
        coll.drop_index("a_1")
        coll.create_index([("a", DESC)], name="a_1")

    between("chunk", action)
    with pytest.raises(senorita.InvalidOperation, match="dropped while"):
        coll.create_index("a")
    assert [index["key"] for index in coll.list_indexes()] == [[("_id", 1)], [("a", -1)]]
    assert_consistent(coll)


@pytest.mark.sync_only
def test_only_the_ends_of_a_build_wait_for_the_disk(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll.insert_many([{"_id": i, "a": i} for i in range(4)])
    monkeypatch.setattr(collection, "_BUILD_CHUNK", 2)
    waited: list[bool | None] = []
    engine = coll.database.cluster._engine
    real = engine.commit

    def commit(batch: Any, read_ts: Any, *, sync: bool | None = None) -> int:
        waited.append(sync)
        return real(batch, read_ts, sync=sync)

    monkeypatch.setattr(engine, "commit", commit)
    coll.create_index("a")
    assert waited == [None, False, False, None]


@pytest.mark.sync_only
def test_a_build_goes_on_in_smaller_steps(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A step that conflicts with another writer is tried again with fewer records, and so
    is one with more entries than a commit can hold."""
    coll.insert_many([{"_id": i, "a": i} for i in range(4500)])
    engine = coll.database.cluster._engine
    real, steps, disturb = WriteBatch.check_many, list[int](), set[int]()

    def check_many(self: WriteBatch, tree: int, keys: list[bytes]) -> None:
        steps.append(len(keys))
        if len(steps) in disturb:
            coll.update_one({"_id": sum(steps[1:]) % 5}, {"$inc": {"b": 1}})
        real(self, tree, keys)

    monkeypatch.setattr(WriteBatch, "check_many", check_many)

    def build() -> list[int]:
        coll.drop_indexes()
        steps.clear()
        coll.create_index("a")
        return steps

    def undisturbed() -> None:
        assert build() == [2000, 2000, 500]

    def disturbed() -> None:
        assert build() == [2000, 500, 125, 248, 496, 992, 1984, 655]

    def too_much() -> None:  # an entry has 27 bytes
        assert build()[:4] == [2000, 500, 125, 248]
        assert max(steps[1:]) <= 500

    unhurried(undisturbed)
    disturb |= {1, 2}
    unhurried(disturbed)
    disturb.clear()
    with monkeypatch.context() as patch:
        patch.setattr(engine, "max_batch_bytes", 8000)
        unhurried(too_much)
        assert_consistent(coll)
        coll.drop_indexes()
        # The entries of one record alone are more than that.
        coll.update_one({"_id": 4400}, {"$set": {"a": list(range(400))}})
        with pytest.raises(senorita.ResourceLimitExceeded, match="one commit"):
            build()
        assert steps[-1] == 1
        assert [index["name"] for index in coll.list_indexes()] == ["_id_"]
    coll.create_index("a")
    assert_consistent(coll)


def test_an_index_that_is_larger_than_the_cache(tmp_path: Path) -> None:
    """Each entry goes to another page, and a commit needs all of its pages in memory."""
    config = DISK_CONFIG.with_overrides(cache_size="256KiB")
    rng = random.Random(1)
    with senorita.open_cluster(tmp_path / "c", create=True, config=config) as cluster:
        coll = cluster["db"]["c"]
        for _ in range(20):
            coll.insert_many([{"text": rng.randbytes(150).hex()} for _ in range(100)])
        coll.create_index("text", unique=True)
        assert_consistent(coll)
        assert cluster.check(deep=True)["ok"]


@pytest.mark.sync_only
def test_truncate_while_an_index_is_made(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It empties also an index that was not there when it began."""
    coll.insert_many([{"_id": i, "a": i} for i in range(5)])
    real, done = senorita.Collection._layout, []

    def layout(self: senorita.Collection, view: Any) -> Any:
        found = real(self, view)
        if not done:
            done.append(True)
            thread = threading.Thread(target=coll.create_index, args=("a",))
            thread.start()
            thread.join()
        return found

    monkeypatch.setattr(senorita.Collection, "_layout", layout)
    assert coll.truncate() == 5
    assert_consistent(coll)
    assert coll.count() == 0 and [index["name"] for index in coll.list_indexes()] == ["_id_", "a_1"]


def test_an_index_on_fields_with_long_names(coll: senorita.Collection) -> None:
    fields = [("customer." + "address." * 9 + name, ASC) for name in ("city", "street")]
    coll.insert_one({"_id": 1})
    name = coll.create_index(fields)
    assert len(name) == 120 and name.startswith("customer.address.")
    assert coll.create_index(fields) == name  # it is the same one
    assert coll.create_index([*fields, ("x", ASC)]) != name
    assert coll.find({fields[0][0]: None}).hint(name).to_list() == [{"_id": 1}]
    coll.drop_index(name)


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
    with senorita.open_cluster(path, create=True, config=DISK_CONFIG) as cluster:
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
    with senorita.open_cluster(path, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["c"]
        assert [i["name"] for i in coll.list_indexes()] == ["_id_", "n_1"]
        assert list(cluster._snapshot().scan(half.tree)) == []
        assert_consistent(coll)


# --- lifecycle --------------------------------------------------------------------


def test_indexes_survive_rename_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "c"
    with senorita.open_cluster(path, create=True, config=DISK_CONFIG) as cluster:
        coll = cluster["db"]["old"]
        coll.create_index("email", unique=True)
        coll.insert_one({"email": "a"})
        coll = coll.rename("new")
    with senorita.open_cluster(path, config=DISK_CONFIG) as cluster:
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


def test_a_change_of_other_fields_leaves_the_indexes_alone(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll.create_index("a")
    coll.create_index("b.c", unique=True)
    coll.insert_many([{"_id": i, "a": i, "b": {"c": i, "d": 0}, "n": 0} for i in range(5)])
    real, asked = _indexes.IndexWriter.change, set()

    def change(self: Any, *args: Any) -> None:
        asked.update(spec.name for spec in self._specs)
        real(self, *args)

    updates: list[tuple[Any, set[str]]] = [
        ({"$inc": {"n": 1}}, set()),
        ({"$set": {"n": 5}, "$setOnInsert": {"a": 1}}, set()),
        ({"$rename": {"n": "m"}}, set()),
        ({"$rename": {"m": "a"}}, {"a_1"}),
        ({"$inc": {"b.d": 1}}, {"b.c_1"}),  # it could be the other field of b
        ({"$unset": {"b": ""}}, {"b.c_1"}),
        ({"$set": {"a": [1, 2]}}, {"a_1"}),
        ({"$set": {"a": 0, "b": 0}}, {"a_1", "b.c_1"}),
    ]
    for update, hear in updates:
        with monkeypatch.context() as patch:
            patch.setattr(_indexes.IndexWriter, "change", change)
            asked.clear()
            assert coll.update_many({}, update).modified_count == 5
            assert asked == hear, update
        assert_consistent(coll)
    assert [index["name"] for index in coll.list_indexes()] == ["_id_", "a_1", "b.c_1"]
    # A record that an update adds is new to every index.
    new = coll.update_one({"_id": 9}, {"$set": {"n": 1}, "$setOnInsert": {"a": 7}}, upsert=True)
    assert new.upserted_id == 9
    assert_consistent(coll)
    assert coll.find({"a": 7}).to_list() == [{"_id": 9, "n": 1, "a": 7}]
    assert coll.find({"b.c": None}).to_list()[-1]["_id"] == 9


@pytest.mark.parametrize(
    "write",
    [
        lambda c: c.insert_one({"_id": 2, "tags": [1, 2]}),
        lambda c: c.insert_many([{"_id": 2}, {"_id": 3, "tags": [1, 2]}]),
        lambda c: c.insert_many([{"_id": 2, "n": 2**130}, {"_id": 3, "tags": [1, 2]}]),
        lambda c: c.update_one({"_id": 1}, {"$push": {"tags": 1}}),
        lambda c: c.update_many({}, {"$set": {"tags": [1, 2]}}),
        lambda c: c.update_one({"_id": 2}, {"$set": {"tags": [1, 2]}}, upsert=True),
        lambda c: c.replace_one({"_id": 1}, {"tags": [1, 2]}),
        lambda c: c.find_one_and_update({"_id": 1}, {"$set": {"tags": [1, 2]}}),
        lambda c: c.import_ndjson(io.StringIO('{"_id": 1, "tags": [1, 2]}'), mode="replace"),
    ],
    ids=["one", "many", "unusual", "$push", "$set", "upsert", "replace", "find and", "import"],
)
def test_every_write_says_that_an_index_has_lists(coll: senorita.Collection, write: Any) -> None:
    """The planner reads such an index differently: or one record would come twice."""
    coll.create_index("n")
    coll.create_index("tags")
    coll.insert_one({"_id": 1, "n": 0})
    assert not any(index["multikey"] for index in coll.list_indexes()[1:])
    write(coll)
    assert [index["multikey"] for index in coll.list_indexes()[1:]] == [False, True]
    found = coll.find({"tags": trusted({"$gte": 1, "$lte": 2})}).to_list()
    assert len(found) == len({record["_id"] for record in found})
    assert_consistent(coll)


def test_many_new_records_come_into_the_indexes_at_once(
    coll: senorita.Collection, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll.create_index([("a", DESC), ("tags", ASC)])
    coll.create_index("u", unique=True)
    real, answers = _indexes.IndexWriter.add, []

    def add(self: Any, *args: Any) -> bool:
        answers.append(real(self, *args))
        return answers[-1]

    monkeypatch.setattr(_indexes.IndexWriter, "add", add)

    def insert(
        records: list[dict[str, Any]], into: Any = coll, *, at_once: bool, wrong: Any = None
    ) -> None:
        answers.clear()
        if wrong is None:
            into.insert_many(records)
        else:
            with pytest.raises(senorita.DuplicateKeyError) as info:
                into.insert_many(records)
            place, value = wrong
            assert info.value.key == {"u": value}
            assert info.value.__notes__[0].startswith(f"This is about record {place} of ")
        assert answers == [at_once]

    insert([{"a": n % 3, "u": n, "tags": [n, "x"]} for n in range(10)], at_once=True)
    assert coll.list_indexes()[1]["multikey"]
    insert([{"a": 1}, {"a": 1, "u": None}, {"u": []}], at_once=True)  # none of them has a value
    # It is taken, or two of them have it, or Rust leaves one of them to Python.
    insert([{"u": 10}, {"u": 3}, {"u": 3}], at_once=False, wrong=(1, 3))
    insert([{"u": 11}, {"u": 12}, {"u": 11.0}], at_once=False, wrong=(2, 11.0))
    insert([{"u": 2**130}, {"u": 13}], at_once=False)
    with pytest.raises(senorita.ValidationError, match="parallel arrays"):
        coll.insert_many([{"a": 1}, {"a": [1], "tags": [1]}])
    with coll.database.cluster.transaction() as txn:
        mine = txn[coll.database.name][coll.name]
        insert([{"u": 14}, {"u": 15}], mine, at_once=True)
        insert([{"u": 16}, {"u": 14}], mine, at_once=False, wrong=(1, 14))
        mine.delete_one({"u": 14})
        insert([{"u": 16}, {"u": 14}], mine, at_once=True)
    assert_consistent(coll)


# --- randomized invariant -----------------------------------------------------------


@pytest.mark.parametrize("seed", range(4))
def test_random_writes_keep_indexes_exact(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["r"]
    coll.create_index("a")
    coll.create_index([("b", DESC), ("a", ASC)])
    coll.create_index("u", unique=True)
    coll.create_index("arr")
    coll.create_index("in.a")
    updates: list[Any] = [
        {"$inc": {"free": 1}},
        {"$inc": {"in.free": 1}},
        {"$set": {"in": {"a": 1}, "free": 2}},
        {"$set": {"in.a": 3}, "$unset": {"b": ""}},
        {"$rename": {"free": "in.a"}},
        {"$rename": {"in.a": "free"}},
        {"$setOnInsert": {"b": "x", "in.a": 5}, "$inc": {"free": 1}},
        {"$unset": {"in": "", "arr": ""}},
    ]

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
        op = rng.randint(0, 7)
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
            elif op == 5:
                coll.update_one({"_id": rng.randint(0, 9)}, rng.choice(updates), upsert=True)
            elif op == 6:
                coll.update_many({"a": rng.randint(0, 5)}, rng.choice(updates))
            else:
                coll.find_one_and_update({"b": "x"}, {"$push": {"arr": rng.randint(0, 3)}})
        except senorita.DuplicateKeyError:
            pass  # the whole batch was rejected; indexes must still be exact
        assert_consistent(coll)
