"""Query planner: plan choice, explain() and result equivalence (both engines)."""

from __future__ import annotations

import os
import random
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import ASC, DESC, F, trusted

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


# --- differential: indexes must never change results ---------------------------------------

VALUES: list[Any] = [-3, -1, 0, 0.5, 1, 2, Decimal("2"), 3, 10, "a", "b", "", None, True, {"x": 1}]


def _record(rng: random.Random, i: int) -> dict[str, Any]:
    doc: dict[str, Any] = {"_id": i}
    for name in ("a", "b", "c"):
        if rng.random() < 0.85:
            doc[name] = rng.choice(VALUES)
    if rng.random() < 0.6:
        doc["arr"] = [rng.choice(VALUES[:9]) for _ in range(rng.randint(0, 3))]
    if rng.random() < 0.5:
        doc["n"] = {"x": rng.choice(VALUES)}
    return doc


def _condition(rng: random.Random) -> Any:
    value = rng.choice(VALUES)
    kind = rng.randint(0, 8)
    if kind == 8:
        return {"$regex": rng.choice(["^a", "b", "^$", "a|b"]), "$options": rng.choice(["", "i"])}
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


# SENORITA_TEST_SEEDS=40 searches much longer.
@pytest.mark.parametrize("seed", range(int(os.environ.get("SENORITA_TEST_SEEDS", "3"))))
def test_every_plan_returns_the_same_results(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["diff"]
    coll.insert_many([_record(rng, i) for i in range(60)])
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
