"""Query planner: plan choice, explain() and result equivalence (both engines)."""

from __future__ import annotations

import os
import random
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import ASC, DESC, F, trusted
from senorita._client._planner import _after, fixed_beginning
from senorita._query import compile_filter

from ._operators import mark


@pytest.fixture
def people(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many(
        [
            {
                "_id": i,
                "email": f"u{i}@x",
                "age": i % 50,
                "city": ["Pune", "Goa", "Delhi"][i % 3],
                "tags": ["a", "b", "c"][: i % 4],
            }
            for i in range(300)
        ]
    )
    coll.create_index("email", unique=True)
    coll.create_index("age")
    coll.create_index([("city", ASC), ("age", DESC)])
    coll.create_index("tags")
    return coll


def test_id_lookups_use_the_primary_tree(people: senorita.Collection) -> None:
    plan = people.find({"_id": trusted({"$in": [5, 7, 999]})}).explain()
    assert (plan.plan, plan.winning_index) == ("IDHACK", "_id_")
    assert (plan.keys_examined, plan.records_examined, plan.returned) == (3, 2, 2)


def test_id_ranges_scan_only_that_slice(people: senorita.Collection) -> None:
    plan = people.find(F._id >= 290).explain()
    assert plan.plan == "COLLSCAN"
    assert plan.records_examined == plan.returned == 10


def test_unique_point_wins(people: senorita.Collection) -> None:
    plan = people.find({"email": "u42@x", "age": 42}).explain()
    assert plan.winning_index == "email_1"
    assert (plan.records_examined, plan.returned) == (1, 1)


def test_longest_equality_prefix_wins(people: senorita.Collection) -> None:
    plan = people.find({"city": "Goa", "age": 10}).explain()
    assert plan.winning_index == "city_1_age_-1"
    assert plan.records_examined == plan.returned


def test_range_scan(people: senorita.Collection) -> None:
    plan = people.find({"age": trusted({"$gte": 45, "$lt": 48})}).explain()
    assert plan.winning_index == "age_1"
    assert plan.records_examined == plan.returned == 18
    assert plan.bounds == {"age": {"gte": 45, "lt": 48}}


def test_index_delivers_the_sort(people: senorita.Collection) -> None:
    plan = people.find({"city": "Pune"}).sort("age", DESC).explain()
    assert (plan.winning_index, plan.sort_in_memory, plan.reverse) == (
        "city_1_age_-1",
        False,
        False,
    )
    plan = people.find({"city": "Pune"}).sort("age", ASC).explain()
    assert (plan.sort_in_memory, plan.reverse) == (False, True)  # scanned backwards
    plan = people.find({}).sort("age").explain()
    assert (plan.winning_index, plan.sort_in_memory) == ("age_1", False)


def test_sorting_by_id_uses_the_primary_order(people: senorita.Collection) -> None:
    plan = people.find({}).sort("_id", DESC).limit(3).explain()
    assert (plan.plan, plan.sort_in_memory, plan.reverse) == ("COLLSCAN", False, True)
    assert [d["_id"] for d in people.find({}, sort=("_id", DESC), limit=3)] == [299, 298, 297]


def test_multikey_index_never_delivers_a_sort(people: senorita.Collection) -> None:
    assert next(i for i in people.list_indexes() if i["name"] == "tags_1")["multikey"]
    plan = people.find({"tags": "b"}).sort("tags").explain()
    assert plan.sort_in_memory


def test_no_usable_index_is_a_full_scan(people: senorita.Collection) -> None:
    plan = people.find({"name": "nobody", "$or": [{"age": 1}, {"age": 2}]}).explain()
    assert (plan.plan, plan.winning_index, plan.records_examined) == ("COLLSCAN", None, 300)


def test_contradictory_conditions_examine_nothing(people: senorita.Collection) -> None:
    plan = people.find((F.age > 10) & (F.age < 5)).explain()
    assert (plan.winning_index, plan.records_examined, plan.returned) == ("age_1", 0, 0)


def test_hints(people: senorita.Collection) -> None:
    assert people.find({"age": 3}).hint("$natural").explain().plan == "COLLSCAN"
    assert people.find({"age": 3}, hint="email_1").explain().winning_index == "email_1"
    with pytest.raises(senorita.ValidationError, match="hint"):
        people.find({}, hint="nope").explain()


def test_explain_on_a_missing_collection(cluster: senorita.Cluster) -> None:
    assert cluster["db"]["none"].find({"a": 1}).explain().plan == "EOF"


def test_writes_use_the_planner_too(people: senorita.Collection) -> None:
    assert people.update_many(F.age < 2, {"$set": {"young": True}}).matched_count == 12
    assert people.delete_one({"email": "u9@x"}).deleted_count == 1
    assert people.count({"young": True}) == 12


def test_limit_without_sort_returns_any_matching_records(people: senorita.Collection) -> None:
    docs = people.find(F.age < 10, limit=5).to_list()
    assert len(docs) == 5
    assert all(d["age"] < 10 for d in docs)


@pytest.mark.parametrize("direction", [ASC, DESC])
def test_other_elements_may_meet_the_other_conditions(
    coll: senorita.Collection, direction: int
) -> None:
    coll.insert_many(
        [
            {"_id": 1, "tags": ["a", "b"]},
            {"_id": 2, "tags": ["a"]},
            {"_id": 3, "tags": "a"},
            {"_id": 4, "tags": [3, "a"]},
        ]
    )
    coll.create_index([("tags", direction)])
    both = [
        ((F.tags == "a") & (F.tags == "b"), [1]),
        (F.tags.contains("a") & F.tags.contains("b"), [1]),
        (F.tags.in_(["b", "x"]) & F.tags.in_(["a", "y"]), [1]),
        ((F.tags < 5) & (F.tags < "x"), [4]),  # one element is a number, one a text
        ((F.tags > 2) & (F.tags >= "a"), [4]),
        ((F.tags > 5) & (F.tags < "x"), []),
    ]
    for spec, ids in both:
        cursor = coll.find(spec)
        assert (cursor.explain().winning_index, [d["_id"] for d in cursor]) == (
            f"tags_{direction}",
            ids,
        ), spec


def _plan(coll: senorita.Collection, condition: Any) -> tuple[str | None, list[Any], int]:
    """The index used, the records found, and how many were read for them."""
    found = coll.find(condition)
    stats = found.explain()
    return stats.winning_index, sorted(d["_id"] for d in found), stats.records_examined


def test_an_element_is_found_by_the_index(coll: senorita.Collection) -> None:
    coll.create_index("tags")
    coll.insert_many([{"_id": i, "tags": [f"t{i % 10}", "all"]} for i in range(50)])
    coll.insert_many([{"_id": 50, "tags": []}, {"_id": 51}, {"_id": 52, "tags": 7}])
    assert _plan(coll, t"'t3' in tags") == ("tags_1", [3, 13, 23, 33, 43], 5)
    assert _plan(coll, t"'t3' in tags and 'all' in tags")[:2] == ("tags_1", [3, 13, 23, 33, 43])
    assert _plan(coll, t"'t3' in tags and 't4' in tags")[:2] == ("tags_1", [])
    assert _plan(coll, t"7 in tags") == ("tags_1", [], 1)  # it is one, but holds none
    assert coll.find(t"'t3' in tags").explain().bounds == {"tags": {"contains": "t3"}}
    # A text can contain it as well, so the index no longer knows every answer.
    coll.insert_one({"_id": 53, "tags": "not3"})
    assert _plan(coll, t"'t3' in tags")[:2] == (None, [3, 13, 23, 33, 43, 53])
    assert _plan(coll, t"7 in tags")[0] == "tags_1"  # but no text contains a number
    coll.delete_one({"_id": 53})
    assert _plan(coll, t"'t3' in tags")[0] is None  # it noted that there was one
    coll.drop_index("tags_1")
    coll.create_index("tags")
    assert _plan(coll, t"'t3' in tags") == ("tags_1", [3, 13, 23, 33, 43], 5)


@pytest.mark.parametrize("value", ["a t3", {"t3": 1}, b"t3"], ids=repr)
def test_what_an_index_does_not_know(coll: senorita.Collection, value: Any) -> None:
    for before in (True, False):  # the index is made before the record, or after it
        coll.drop()
        if before:
            coll.create_index([("kind", ASC), ("tags", ASC)])
        coll.insert_many([{"_id": 1, "tags": ["t3"]}, {"_id": 2, "tags": ["x"]}])
        coll.update_one({"_id": 2}, {"$set": {"tags": value}})
        if not before:
            coll.create_index([("kind", ASC), ("tags", ASC)])
        ids = [1] if isinstance(value, bytes) else [1, 2]
        assert _plan(coll, t"kind is None and 't3' in tags")[:2] == ("kind_1_tags_1", ids)
        assert coll.count(t"kind is None and {b't3'} in tags") == (isinstance(value, bytes))


def test_a_beginning_is_found_by_the_index(coll: senorita.Collection) -> None:
    names = [
        "Desk",
        "Desk lamp",
        "Des",
        "Desl",
        "desk",
        "Dess",
        "Lamp",
        "Desk\x00",
        "Desk\U0010ffff",
    ]
    coll.insert_many([{"_id": i, "name": name} for i, name in enumerate([*names, ["Desk 2"], 5])])
    for direction in (ASC, DESC):
        name = coll.create_index([("other", ASC), ("name", direction)])
        only_texts = coll.create_index([("name", direction)])
        assert _plan(coll, t"name.startswith('Desk')")[:2] == (only_texts, [0, 1, 7, 8, 9])
        assert _plan(coll, t"name.startswith('Desk') and other is None")[:2] == (
            name,
            [0, 1, 7, 8, 9],
        )
        coll.drop_indexes()
    coll.delete_one({"_id": 9})  # the only list: now both ends of the range hold
    for direction in (ASC, DESC):
        index = coll.create_index([("name", direction)])
        assert _plan(coll, t"name.startswith('Desk')")[:2] == (index, [0, 1, 7, 8])
        assert _plan(coll, t"name.startswith('Desk')")[2] <= 5
        assert _plan(coll, t"name.startswith('Desk') and name > 'Desk'")[:2] == (index, [1, 7, 8])
        assert _plan(coll, {"name": trusted({"$regex": "^Des."})})[:2] == (
            index,
            [0, 1, 3, 5, 7, 8],
        )
        assert _plan(coll, t"name.lower().startswith('desk')")[0] is None
        assert coll.find(t"name.startswith('Desk')").explain().bounds == {
            "name": {"startswith": "Desk"}
        }
        coll.drop_indexes()


@pytest.mark.parametrize(
    ("pattern", "options", "text"),
    [
        ("^abc", "", "abc"),
        ("^abc.*x", "s", "abc"),
        ("^ab+c", "", "ab"),
        ("^abc*", "", "ab"),
        ("^abc?d", "", "ab"),
        ("^abc{0,2}", "", "ab"),
        (r"^a\.b\ c\-d", "", "a.b c-d"),
        (r"^a\d", "", "a"),
        (r"^a\\b", "", "a\\b"),
        (r"^a\<b", "", "a"),  # the beginning of a word
        ("^a(b|c)", "", ""),
        ("^a|b", "", ""),
        (r"^a\|b", "", "a|b"),
        ("^[a]b", "", ""),
        ("^(?i)abc", "", ""),
        ("abc", "", ""),
        ("^abc", "i", ""),
        ("^abc", "m", ""),
        ("^a b", "x", ""),
        ("^", "", ""),
        ("", "", ""),
    ],
)
def test_the_fixed_beginning_of_a_pattern(pattern: str, options: str, text: str) -> None:
    assert fixed_beginning(pattern, options) == text


def test_the_first_text_after_a_beginning() -> None:
    assert _after("ab") == "ac"
    assert _after("a\ud7ff") == "a\ue000"
    assert _after("a\U0010ffff\U0010ffff") == "b"
    assert _after("\U0010ffff") is None


def test_a_unique_index_is_read_backwards_at_once(coll: senorita.Collection) -> None:
    """Only records without a value can tie in a unique index, and those are read
    forwards. So nothing has to be put in order, and no more is read than asked for."""
    records = [{"_id": i, "n": i if i % 3 else None, "user": i % 2} for i in range(30)]
    coll.insert_many(random.Random(1).sample(records, 30))
    coll.create_index("n", unique=True)
    coll.create_index([("user", ASC), ("n", DESC)], unique=True)
    values = [i for i in range(29, -1, -1) if i % 3]
    nothing = [i for i in range(30) if i % 3 == 0]
    for limit in (1, 5, 20, 24, 30):
        newest = coll.find({}, sort=[("n", DESC)], limit=limit)
        assert [d["_id"] for d in newest] == (values + nothing)[:limit]
        stats = coll.find({}, sort=[("n", DESC)], limit=limit).explain()
        assert (stats.winning_index, stats.reverse, stats.records_examined) == ("n_1", True, limit)
    of_one = coll.find({"user": 1}, sort=[("n", ASC)], limit=7)  # nothing comes first
    assert [d["_id"] for d in of_one] == [3, 9, 15, 21, 27, 1, 5]
    stats = coll.find({"user": 1}, sort=[("n", ASC)], limit=7).explain()
    assert (stats.winning_index, stats.reverse, stats.records_examined) == ("user_1_n_-1", True, 7)


def test_many_values_in_descending_order(coll: senorita.Collection) -> None:
    """Records with the same value are together, and are read forwards."""
    coll.insert_many([{"_id": i, "city": ["Goa", "Pune", "Delhi"][i % 3]} for i in range(30)])
    coll.create_index("city")
    found = coll.find(F.city.in_(["Pune", "Goa"]), sort=[("city", DESC)], limit=12)
    assert [d["_id"] for d in found] == [*range(1, 30, 3), 0, 3]
    stats = coll.find(F.city.in_(["Pune", "Goa"]), sort=[("city", DESC)], limit=12).explain()
    assert (stats.reverse, stats.records_examined) == (True, 12)


def test_no_more_is_read_than_asked_for(coll: senorita.Collection) -> None:
    """The engine looks for the matches itself, and stops at the last one needed."""
    coll.insert_many(
        [{"_id": i, "k": i % 100, "n": i, "t": [i % 100, i % 7 + 200]} for i in range(3000)]
    )
    coll.create_index("k")
    coll.create_index("t")
    rare = {"n": trusted({"$in": [250, 1250, 2950]})}
    since = {"k": 7, "n": trusted({"$gte": 1000})}  # 107, 207 and so on in between
    for spec, skip, limit, plan, examined, returned in (
        (rare, 0, 1, "COLLSCAN", 251, 1),
        (rare, 0, 2, "COLLSCAN", 1251, 2),
        (rare, 1, 1, "COLLSCAN", 1251, 1),
        (rare, 0, 3, "COLLSCAN", 2951, 3),
        (rare, 0, 4, "COLLSCAN", 3000, 3),
        (rare, 0, 0, "COLLSCAN", 3000, 3),  # no limit
        ({}, 5, 2, "COLLSCAN", 7, 2),
        (since, 0, 1, "IXSCAN", 11, 1),
        (since, 2, 3, "IXSCAN", 15, 3),
        (since, 0, 0, "IXSCAN", 30, 20),
        ({"t": 7}, 0, 1, "IXSCAN", 1, 1),  # one entry for each record: no need to compare them
        ({"t": 7}, 0, 0, "IXSCAN", 30, 30),
        ({"_id": trusted({"$in": list(range(500))})}, 0, 3, "IDHACK", 3, 3),
    ):
        stats = coll.find(spec, skip=skip, limit=limit).explain()
        assert (stats.plan, stats.records_examined, stats.returned) == (plan, examined, returned)
        assert stats.keys_examined == (0 if plan == "COLLSCAN" else examined)
        found = coll.find(spec, skip=skip, limit=limit).to_list()
        assert len(found) == returned
    # A sort in memory needs them all.
    assert coll.find(rare, sort="t", limit=1).explain().records_examined == 3000


def test_a_record_with_several_entries_comes_once(coll: senorita.Collection) -> None:
    coll.insert_many([{"_id": i, "t": [i % 3, 5, i % 4 + 10], "n": i % 2} for i in range(600)])
    coll.create_index("t")
    coll.create_index([("t", ASC), ("n", ASC)])
    ids = list(range(600))
    for spec in (
        {"t": trusted({"$in": [0, 1, 2, 5]})},
        {"t": trusted({"$gte": 0})},
        {"t": trusted({"$gte": 0}), "n": 1},
        {"t": 5, "n": trusted({"$gte": 0})},
        {"t": 5, "n": 1},
    ):
        pred = compile_filter(spec)
        want = [i for i in ids if pred({"t": [i % 3, 5, i % 4 + 10], "n": i % 2})]
        for hint in ("t_1", "t_1_n_1"):
            cursor = coll.find(spec, hint=hint)
            assert cursor.explain().winning_index == hint
            assert sorted(d["_id"] for d in cursor) == want, (spec, hint)
            some = coll.find(spec, hint=hint, limit=100).to_list()
            assert len({d["_id"] for d in some}) == min(100, len(want))
        assert coll.count(spec) == len(want)


# --- differential: indexes must never change results ---------------------------------------

VALUES: list[Any] = [
    -3,
    "ab",
    0,
    0.5,
    1,
    2,
    Decimal("2"),
    3,
    "a",
    10,
    "b",
    "",
    None,
    True,
    {"x": 1},
]


def _record(rng: random.Random, i: int, with_texts: bool = False) -> dict[str, Any]:
    doc: dict[str, Any] = {"_id": i}
    for name in ("a", "b", "c"):
        if rng.random() < 0.85:
            doc[name] = rng.choice(VALUES)
    if rng.random() < 0.6:
        doc["arr"] = [rng.choice(VALUES[:9]) for _ in range(rng.randint(0, 3))]
        if with_texts and rng.random() < 0.3:
            doc["arr"] = rng.choice(["ab", "", {"a": 1}, 3])
    if rng.random() < 0.5:
        doc["n"] = {"x": rng.choice(VALUES)}
    return doc


def _condition(rng: random.Random) -> Any:
    value = rng.choice(VALUES)
    kind = rng.randint(0, 11)
    if kind == 9:
        return {"$contains": value}
    if kind == 10:
        return {"$length": rng.choice([1, {"$gt": 1}, {"$ne": 2}])}
    if kind == 11:
        return {"$truthy": rng.random() < 0.5}
    if kind == 8:
        pattern = rng.choice(["^a", "b", "^$", "a|b", "^ab", "^ab?", "^b"])
        return {"$regex": pattern, "$options": rng.choice(["", "", "i"])}
    if kind == 0:
        return value
    if kind == 1:
        return {"$in": rng.sample(VALUES, rng.randint(1, 4))}
    if kind in (2, 3):
        ops = rng.sample(["$gt", "$gte", "$lt", "$lte"], rng.randint(1, 2))
        return {op: rng.choice(VALUES[:12]) for op in ops}
    if kind == 4:
        return {"$ne": value}
    if kind == 5:
        return {"$exists": rng.random() < 0.5}
    if kind == 6:
        return {"$eq": value, "$gte": rng.choice(VALUES[:9])}
    return {"$nin": rng.sample(VALUES, 2)}


def _filter(rng: random.Random) -> dict[str, Any]:
    fields = ["a", "b", "c", "arr", "n.x", "_id"]
    spec: dict[str, Any] = {}
    for name in rng.sample(fields, rng.randint(0, 3)):
        spec[name] = (
            _condition(rng) if name != "_id" else rng.choice([rng.randint(0, 60), {"$gt": 30}])
        )
    if rng.random() < 0.35:  # often more than one condition on the same field
        spec["$and"] = [{rng.choice(fields[:4]): _condition(rng)} for _ in range(rng.randint(1, 3))]
    if rng.random() < 0.1:
        spec["$or"] = [{"a": 1}, {"b": "a"}]
    marked: dict[str, Any] = mark(spec)
    return marked


def _sort(rng: random.Random) -> list[tuple[str, int]] | None:
    if rng.random() < 0.3:
        return None
    return [(f, rng.choice([1, -1])) for f in rng.sample(["a", "b", "c", "_id"], rng.randint(1, 2))]


def _pages(
    coll: senorita.Collection, spec: Any, sort: Any, size: int, hint: str | None
) -> list[Any]:
    """The whole result, page by page."""
    found: list[Any] = []
    token = None
    while True:
        page = coll.find(spec, sort=sort, limit=size, after=token, hint=hint)
        ids = [d["_id"] for d in page]
        found += ids
        token = page.last_token
        if len(ids) < size:
            return found


# Through asyncio, it is the same planner, but takes twenty times as long.
@pytest.mark.sync_only
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_of_unique_indexes_returns_the_same_results(
    cluster: senorita.Cluster, seed: int
) -> None:
    """Many records have no value for a unique field, so they tie."""
    rng = random.Random(seed)
    coll = cluster["db"]["diff"]
    numbers, texts = iter(rng.sample(range(100), 50)), iter(rng.sample(range(100, 200), 50))
    records: list[dict[str, Any]] = []
    for i in rng.sample(range(50), 50):
        record: dict[str, Any] = {"_id": i, "a": rng.choice([1, 2, "x", None])}
        for name, value in (("u", next(numbers)), ("v", str(next(texts)))):
            if rng.random() < 0.7:
                record[name] = value if rng.random() < 0.6 else None
        records.append(record)
    coll.insert_many(records[:25])
    names = [
        coll.create_index("u", unique=True),
        coll.create_index([("v", DESC)], unique=True),
        coll.create_index([("a", ASC), ("u", DESC)], unique=True),
        coll.create_index([("a", DESC), ("v", DESC), ("u", ASC)], unique=True),
        coll.create_index([("u", ASC), ("v", ASC)], unique=True),
    ]
    coll.insert_many(records[25:])
    for _ in range(60):
        spec: dict[str, Any] = {}
        for name, some in (
            ("a", [1, 2, "x", None]),
            ("u", [None, 20, 50, 80]),
            ("v", [None, "150"]),
        ):
            if rng.random() < 0.4:
                value = rng.choice(some)
                spec[name] = rng.choice(
                    [
                        value,
                        {"$in": rng.sample(some, 2)},
                        {rng.choice(["$gt", "$gte", "$lt", "$lte"]): value},
                    ]
                )
        spec = mark(spec)
        sort = [(f, rng.choice([1, -1])) for f in rng.sample(["a", "u", "v"], rng.randint(1, 3))]
        skip, limit = rng.choice([0, 0, 2]), rng.choice([0, 1, 3, 9])
        size = rng.choice([1, 4, 10])
        expected = [d["_id"] for d in coll.find(spec, sort=sort, hint="$natural")]
        for hint in [None, *names]:
            where = f"filter={spec} sort={sort} skip={skip} limit={limit} hint={hint}"
            got = coll.find(spec, sort=sort, skip=skip, limit=limit, hint=hint)
            assert [d["_id"] for d in got] == expected[skip:][: limit or None], where
        hint = rng.choice([None, *names])
        assert _pages(coll, spec, sort, size, hint) == expected, f"{spec} {sort} {size} {hint}"
    assert cluster.check(deep=True)["ok"]


# SENORITA_TEST_SEEDS=40 searches much longer.
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_returns_the_same_results(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["diff"]
    coll.insert_many([_record(rng, i, with_texts=seed % 2 == 1) for i in range(60)])
    names = [
        coll.create_index("a"),
        coll.create_index([("b", DESC)]),
        coll.create_index([("a", ASC), ("c", DESC)]),
        coll.create_index([("c", ASC), ("b", ASC), ("a", DESC)]),
        coll.create_index("arr"),
        coll.create_index("n.x"),
    ]
    for _ in range(120):
        spec, sort = _filter(rng), _sort(rng)
        skip, limit = rng.choice([0, 0, 2]), rng.choice([0, 0, 3, 7])

        def run(
            hint: str | None,
            *,
            spec: Any = spec,
            sort: Any = sort,
            skip: int = skip,
            limit: int = limit,
        ) -> list[Any]:
            return [d["_id"] for d in coll.find(spec, sort=sort, skip=skip, limit=limit, hint=hint)]

        expected = run("$natural")
        for hint in [None, *names]:
            got = run(hint)
            where = f"filter={spec} sort={sort} skip={skip} limit={limit} hint={hint}"
            if sort is not None:
                assert got == expected, where  # sorted results: identical sequence
            elif not limit and not skip:
                assert sorted(got) == sorted(expected), where
            else:  # unsorted with skip/limit: any matching records of the right count
                assert len(got) == len(expected), where
                full = {d["_id"] for d in coll.find(spec, hint="$natural")}
                assert set(got) <= full, where
