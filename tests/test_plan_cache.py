"""The plan cache and the work of each call (M6 design, step 4). A query that
comes from the cache must answer, fail and explain itself exactly as one
compiled anew."""

from __future__ import annotations

import datetime as dt
import enum
import gc
import itertools
import math
import random
import re
import uuid
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita import F, InvalidOperation, ValidationError, literal, trusted
from senorita._client import _planner, _plans, collection
from senorita._client.collection import Collection
from senorita._query import compile_filter, compile_query, filter_key, shape

UTC = dt.UTC
NOW = dt.datetime.now(UTC)
PLUS_2 = dt.timezone(dt.timedelta(hours=2))


class Status(enum.StrEnum):
    OPEN = "open"


# --- the key ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "spec",
    [
        {"a": 1, "b": "x", "c": [1, 2.5], "d": None},
        {"t": dt.datetime(2020, 1, 1, tzinfo=UTC), "n": dt.datetime(2020, 1, 1), "d": NOW.date()},
        {"a": trusted({"$gt": 5, "$in": [1, 2]}), "$or": [{"b": 1}, {"c": b"x"}]},
        {"s": Status.OPEN, "r": re.compile("a.c", re.I), "u": uuid.UUID(int=3)},
        {"a": literal("$x"), "b": trusted({"$not": trusted({"$gt": 1})})},
        ((F.a > 1) & (F.b == "x")).spec,
        ((F.a > 1.5) & (F.b <= NOW) & F.c.in_([1, 2.5]) & (F.d == [1, "x"])).spec,
    ],
)
def test_the_same_filter_has_the_same_key(spec: dict[str, Any]) -> None:
    key = filter_key(spec)
    assert key is not None and key == filter_key(dict(spec))
    hash(key)


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ({"a": 1}, {"a": 1.0}),
        ({"a": 1}, {"a": True}),
        ({"a": "1"}, {"a": b"1"}),
        ({"a": 1, "b": 2}, {"b": 2, "a": 1}),
        ({"a": trusted({"$gt": 1})}, {"a": {"$gt": 1}}),
        ({"a": literal("x")}, {"a": "x"}),
        ({"a": literal(1)}, {"a": literal(1.0)}),
        ({"a": literal([1, 2])}, {"a": literal((1, 2))}),
        ({"a": [1, 2]}, {"a": (1, 2)}),
        ({"a": Status.OPEN}, {"a": "open"}),
        ({"a": dt.date(2020, 1, 1)}, {"a": dt.datetime(2020, 1, 1)}),
        ({"a": dt.datetime(2020, 1, 1)}, {"a": dt.datetime(2020, 1, 1, tzinfo=UTC)}),
        ({"a": re.compile("x")}, {"a": re.compile("x", re.I)}),
        ({"$and": [{"a": 1}]}, {"$or": [{"a": 1}]}),
    ],
)
def test_different_filters_have_different_keys(one: dict[str, Any], other: dict[str, Any]) -> None:
    assert filter_key(one) is not None and filter_key(other) is not None
    assert filter_key(one) != filter_key(other)


@pytest.mark.parametrize(
    "spec",
    [
        {"a": 0.0},  # equal to -0.0, which is shown otherwise
        {"a": -0.0},
        {"a": float("nan")},
        {"a": Decimal("1.0")},  # equal to Decimal("1")
        {"a": dt.datetime(2020, 1, 1, tzinfo=PLUS_2)},
        # == UTC, but shown otherwise. (timezone(timedelta(0)) is UTC itself.)
        {"a": dt.datetime(2020, 1, 1, tzinfo=dt.timezone(dt.timedelta(0), "GMT"))},
        {"a": dt.datetime(2020, 1, 1, fold=1)},
        {"a": {"x": 1}},  # a dict compared whole: the cache would keep the caller's dict
        {"a": trusted({"$in": [{"x": 1}]})},
        {"a": literal(-0.0)},
        {"a": trusted({"$gt": literal(Decimal("1.0"))})},
        {"a": literal(dt.datetime(2020, 1, 1, tzinfo=PLUS_2))},
        {"a": literal({"x": 1})},
        {"a": object()},
        {1: "x"},
        {"a": trusted({"$in": list(range(1000))})},  # too long to be worth keeping
    ],
)
def test_filters_that_equality_does_not_pin_down_are_not_kept(spec: dict[Any, Any]) -> None:
    assert filter_key(spec) is None


def test_deep_filters_are_not_kept() -> None:
    spec: dict[str, Any] = {"a": 1}
    for _ in range(150):
        spec = {"$and": [spec]}
    assert filter_key(spec) is None


# --- on a cluster -------------------------------------------------------------------------

VALUES: list[Any] = [
    0,
    0.0,
    -0.0,
    1,
    1.0,
    True,
    False,
    "1",
    b"1",
    None,
    Decimal("1"),
    Decimal("1.0"),
    float("nan"),
    float("inf"),
    dt.datetime(2020, 1, 1, 12, tzinfo=UTC),
    dt.datetime(2020, 1, 1, 14, tzinfo=PLUS_2),  # the same moment
    dt.date(2020, 1, 1),
    [1, 2],
    {"x": 1},
    uuid.UUID(int=1),
]


def test_kept_queries_answer_as_new_ones(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    docs = [{"_id": i, "v": v} for i, v in enumerate(VALUES)]
    coll.insert_many(docs)
    coll.create_index("v")
    # Each filter runs twice, the second time from the cache, and filters on
    # values that are equal but not the same follow one another.
    for value in VALUES:
        for spec in (
            {"v": value},
            {"v": trusted({"$gte": value})},
            {"v": trusted({"$in": [value, "other"]})},
            {"v": trusted({"$ne": value})},
        ):
            pred = compile_filter(spec)
            want = sorted(d["_id"] for d in docs if pred(d))
            for _ in range(2):
                assert sorted(d["_id"] for d in coll.find(spec)) == want, spec
                assert coll.count(spec) == len(want)
                found = coll.find_one(spec)
                assert (found["_id"] if found else None) in (want or [None])


def test_plans_follow_the_indexes(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": i, "k": i % 10} for i in range(100)])
    query = {"k": 3}
    want = list(range(3, 100, 10))
    assert coll.find(query).explain().plan == "COLLSCAN"
    name = coll.create_index("k")
    assert coll.find(query).explain().plan == "IXSCAN"
    assert sorted(d["_id"] for d in coll.find(query)) == want
    assert coll.find_one(query, sort="_id") == {"_id": 3, "k": 3}
    coll.drop_index(name)
    assert coll.find(query).explain().plan == "COLLSCAN"
    assert sorted(d["_id"] for d in coll.find(query)) == want
    coll.drop()  # and made again: a new tree
    coll.insert_one({"_id": "new", "k": 3})
    assert coll.find_one(query) == {"_id": "new", "k": 3}
    assert coll.update_one(query, {"$set": {"k": 4}}).modified_count == 1
    assert coll.find_one(query) is None


@pytest.mark.sync_only
def test_long_texts_are_not_kept(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "a": "x" * 9000, "b": 2})
    kept, projections = cluster._plans._entries, shape._compiled
    for text, more in (("x" * 9000, 0), ("x" * 100, 1)):
        for spec in ({"a": text}, {"a": trusted({"$in": [text, text + "y"]})}):
            before = len(kept)
            assert (coll.find_one(spec) is None) is bool(more)
            assert len(kept) == before + more
        projections.clear()
        assert coll.find_one({"_id": 1}, ["b", text]) == {"_id": 1, "b": 2}
        assert len(projections) == more


def test_a_filter_changed_after_use_is_a_new_query(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": 1, "a": 1}, {"_id": 2, "a": 2}])
    spec: dict[str, Any] = {"a": 1}
    assert coll.find_one(spec) == {"_id": 1, "a": 1}
    spec["a"] = 2
    assert coll.find_one(spec) == {"_id": 2, "a": 2}
    spec["b"] = 1
    assert coll.find_one(spec) is None
    values = [1]
    assert [d["_id"] for d in coll.find({"a": trusted({"$in": values})})] == [1]
    values.append(2)
    assert sorted(d["_id"] for d in coll.find({"a": trusted({"$in": values})})) == [1, 2]


def test_invalid_filters_fail_every_time(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "a": 1})
    for _ in range(2):
        with pytest.raises(ValidationError, match="refused in a plain dict"):
            coll.find_one({"a": {"$gt": 0}})
        with pytest.raises(ValidationError, match="unknown operator"):
            list(coll.find({"a": trusted({"$nope": 1})}))
        with pytest.raises(ValidationError, match="does not name an index"):
            list(coll.find({"a": 1}).hint("missing"))


def test_explain_reports_are_copies(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many([{"_id": i, "a": i} for i in range(5)])
    first = coll.find({"a": 1}).explain()
    first.bounds["a"]["eq"].append(99)
    first.candidates.clear()
    again = coll.find({"a": 1}).explain()
    assert again.bounds == {"a": {"eq": [1]}}
    assert again.candidates and again.winning_index == "a_1"


def test_find_one_is_find_limit_one(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("k")
    coll.insert_many([{"_id": i, "k": i % 7, "s": str(i)} for i in range(50)])
    cases: list[tuple[Any, Any, Any]] = [
        ({}, None, None),
        (None, None, None),
        ({"k": 3}, None, None),
        ({"k": 3}, {"s": 1}, None),
        ({"k": 3}, None, [("_id", -1)]),
        ({"s": "7"}, ["k"], None),
        (F.k > 4, None, "s"),
        ({"k": 99}, None, None),
        ({"_id": 5}, {"k": 0}, "s"),  # with a sort: not the _id fast path
    ]
    for filter, projection, sort in cases:
        want = coll.find(filter, projection, sort=sort).limit(1).to_list()
        for _ in range(2):
            assert coll.find_one(filter, projection, sort=sort) == (want[0] if want else None)
    before = cluster.metrics()["operations"]["find"]["count"]
    coll.find_one({"k": 3})
    coll.find_one({"k": 3}, sort="s")
    assert cluster.metrics()["operations"]["find"]["count"] == before + 2
    with pytest.raises(ValidationError):
        coll.find_one({"k": 3}, {"a": 1, "b": 0})  # a projection that mixes
    with pytest.raises(ValidationError, match="timeout"):
        coll.find_one({"k": 3}, timeout="never")


def test_find_one_on_a_closed_cluster() -> None:
    cluster = senorita.open_cluster()
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 1, "k": 1})
    cluster.close()
    with pytest.raises(InvalidOperation, match="closed"):
        coll.find_one({"k": 1})


def test_layout_changes_take_effect_at_once(cluster: senorita.Cluster) -> None:
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    name = coll.create_index("seen")
    coll.insert_one({"_id": 1, "seen": NOW - dt.timedelta(hours=2)})
    earlier = {"seen": trusted({"$lt": NOW})}
    assert coll.find_one({"_id": 1}) is not None
    assert coll.find_one(earlier) is not None
    coll.set_expire_after(name, "1h")
    assert coll.find_one({"_id": 1}) is None
    assert coll.find_one(earlier) is None
    assert coll.count() == 0
    coll.set_expire_after(name, None)
    assert coll.find_one({"_id": 1}) is not None
    assert coll.find_one(earlier) is not None


def test_transactions_see_their_own_collections(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_one({"_id": 0, "a": 1})
    assert coll.find_one({"a": 1}) == {"_id": 0, "a": 1}
    with cluster.transaction() as txn:
        new = txn["db"]["new"]
        new.insert_one({"_id": 1, "a": 1})
        assert new.find_one({"a": 1}) == {"_id": 1, "a": 1}
        assert cluster["db"]["new"].find_one({"a": 1}) is None
        assert new.update_one({"a": 1}, {"$set": {"a": 2}}).modified_count == 1
        assert txn["db"]["c"].find_one({"a": 1}) == {"_id": 0, "a": 1}
    assert cluster["db"]["new"].find_one({"a": 2}) == {"_id": 1, "a": 2}


# --- filters that differ only in their values ---------------------------------------------


@pytest.mark.parametrize("naive", ["reject", "utc"])
@pytest.mark.parametrize(
    "names", [("a",), ("a.b",), ("a", "b"), ("b", "a", "a.b"), tuple("abcdefgh")]
)
def test_equalities_are_compiled_as_other_filters_are(names: tuple[str, ...], naive: Any) -> None:
    config = senorita.Config(naive_datetime=naive)
    plans = _plans.Plans(config)
    single = [v for v in VALUES if type(v) not in (type(None), list, dict)]
    if naive == "utc":
        single.append(dt.datetime(2020, 1, 1, 12))
    docs = [{}, *({"a": v} for v in VALUES), *({"a": {"b": v}, "b": [v]} for v in VALUES)]
    if len(names) < 3:
        choices = list(itertools.product(single, repeat=len(names)))
    else:
        choices = [tuple(random.Random(n).choices(single, k=len(names))) for n in range(200)]
    for values in choices:
        for wrap in (lambda v: v, literal):
            spec = {name: wrap(value) for name, value in zip(names, values, strict=True)}
            quick = plans._equalities(b"c", spec)
            assert quick is not None
            read: set[str] = set()
            pred, program = compile_query(spec, config, read)
            assert (quick.program, quick.fields) == (program, read)
            assert quick.bounds == _planner.extract_bounds(spec, config.naive_datetime)
            assert quick.bounds.complete
            assert [quick.pred(doc) for doc in docs] == [pred(doc) for doc in docs]
    assert len(plans._shapes) == 1


@pytest.mark.parametrize(
    "spec",
    [
        {},
        None,
        {"a": None},
        {"a": 1, "b": None},
        {"a": [1]},
        {"a": literal([1])},
        {"a": {"b": 1}},
        {"a": trusted({"$gt": 1})},
        {"a": trusted({"$eq": 1})},
        {"a": re.compile("x")},
        {"a": Status.OPEN},
        {"$or": 1},
        {"a": 1, "$and": "x"},
        {"a..b": 1},
        {1: 1},
        dict.fromkeys("abcdefghi", 1),
        {"a" * 10_000: 1},
        F.a == 1,
    ],
)
def test_what_is_compiled_as_a_filter_of_any_kind(spec: Any) -> None:
    assert _plans.Plans(senorita.Config())._equalities(b"c", spec) is None


def test_errors_of_equalities_are_those_of_other_filters() -> None:
    config = senorita.Config()  # refuses datetimes without a zone
    naive = dt.datetime(2020, 1, 1)
    for spec in ({"a": naive}, {"b": 1, "a": naive, "c..d": 1}, {"c..d": 1, "a": naive}):
        with pytest.raises(ValidationError) as usual:
            compile_query(spec, config)
        for _ in range(2):
            with pytest.raises(ValidationError) as quick:
                _plans.Plans(config).compiled(b"c", spec)
            assert str(quick.value) == str(usual.value)


INDEXES: list[Any] = [
    "a",
    "b",
    [("a", 1), ("b", -1)],
    [("b", -1), ("a", -1), ("c", 1)],
    [("c", 1), ("a", 1)],
    [("a", -1), ("_id", 1)],
    [("b", 1), ("_id", -1), ("a", 1)],
    [("a", 1), ("c", 1), ("b", -1)],
    "d",
    [("d", 1), ("b", 1)],
]


@pytest.mark.parametrize("seed", range(6))
@pytest.mark.sync_only
def test_plans_for_equalities_are_the_planner_s(cluster: senorita.Cluster, seed: int) -> None:
    rng = random.Random(seed)
    coll = cluster["db"]["c"]
    kept = 0
    for unique, some in itertools.product((False, True), range(4)):
        coll.drop()
        values = [0, -0.0, 1.5, math.inf, math.nan, 10**30, Decimal(3), True, NOW]
        values += ["", "x", "x" * 300, b"", b"x", dt.date(2020, 1, 1), uuid.UUID(int=7)]
        coll.insert_many(
            {"_id": n, "a": n, "b": rng.choice(values), "c": n % 3, "d": [n, "x"]}
            for n in range(30)
        )
        for fields in rng.sample(INDEXES, some):
            coll.create_index(fields, unique=unique and "a" in str(fields))
        for names in (["a"], ["b"], ["a", "b"], ["b", "a"], ["c", "b"], ["d"], ["a", "_id"]):
            for number in range(4):
                spec = {name: rng.choice([*values, number]) for name in names}
                for count in (False, True):
                    query = cluster._plans.compiled(coll._catalog_key, spec)
                    with coll._ctx._read() as view:
                        layout = coll._layout(view)
                        assert layout is not None
                        stop = rng.choice([None, 1, 10])
                        plan = query.plan(coll._ctx, view, layout, None, stop=stop, count=count)
                        trial = _planner.Trial(view, layout.tree, query.matcher, stop)
                        bounds = _planner.extract_bounds(spec, cluster.config.naive_datetime)
                        want = _planner.plan_query(
                            bounds, layout.specs, None, trial=trial, count=count
                        )
                        assert plan == want, (spec, layout.specs, count)
        kept += sum(len(shape.known) for shape in cluster._plans._shapes.values())
        cluster._plans.clear()
    assert kept > 10


def test_the_next_value_needs_no_planner(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": n, "a": n, "b": n % 5, "c": [n, "x"]} for n in range(50)])
    coll.create_index("a", unique=True)
    coll.create_index([("b", -1), ("a", 1)])
    coll.create_index("c")
    planned = 0
    real = _plans.plan_query

    def noted(*args: Any, **options: Any) -> Any:
        nonlocal planned
        planned += 1
        return real(*args, **options)

    monkeypatch.setattr(_plans, "plan_query", noted)
    for ask, finds in {
        lambda n: coll.find_one({"a": n}): lambda n: {"_id": n, "a": n, "b": n % 5, "c": [n, "x"]},
        lambda n: coll.find_one(F.c == n, ["_id"]): lambda n: {"_id": n},
        lambda n: len(coll.find({"b": n}).to_list()): lambda n: 10 if n < 5 else 0,
        lambda n: coll.count({"b": n}): lambda n: 10 if n < 5 else 0,
        lambda n: coll.update_one({"a": n, "b": n % 5}, t"b = {n % 5}").matched_count: lambda n: 1,
    }.items():
        planned = 0
        assert [ask(n) for n in range(20)] == [finds(n) for n in range(20)]
        assert planned == 1
    assert coll.find({"a": 3}, hint="$natural").explain().plan == "COLLSCAN"
    # A count takes any index that has just the records that match.
    coll.create_index("b")
    planned = 0
    assert [coll.count({"b": n}) for n in range(20)] == [10] * 5 + [0] * 15
    assert planned == 1
    # Not for long: another index may be better now.
    planned = 0
    coll.create_index([("a", 1), ("c", 1)])
    for n in range(5):
        assert coll.find_one({"a": n}, {"_id": 1}) == {"_id": n}
    assert planned == 1
    coll.drop_index("a_1")
    assert coll.find_one({"a": 7}, {"_id": 1}) == {"_id": 7}
    assert coll.find({"a": 8}).explain().winning_index == "a_1_c_1"


def test_only_so_many_are_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_plans, "_ENTRIES", 5)
    plans = _plans.Plans(senorita.Config())
    for n in range(12):
        plans.compiled(b"c", {f"f{n}": n})
        assert len(plans._shapes) == len(plans._entries) == n % 5 + 1


@pytest.fixture
def quick(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """For each query for one value, whether an index led to the record at once."""
    asked: list[bool] = []
    real = Collection._find_by_key

    def noted(self: Any, *args: Any) -> Any:
        done, found = real(self, *args)
        if args[-1] is not None:
            asked.append(done)
        return done, found

    monkeypatch.setattr(Collection, "_find_by_key", noted)
    return asked


@pytest.mark.sync_only
@pytest.mark.parametrize("seed", range(4))
def test_one_value_leads_to_the_record_at_once(
    cluster: senorita.Cluster, quick: list[bool], seed: int
) -> None:
    """Whatever happens to the records and the indexes meanwhile."""
    rng = random.Random(seed)
    cluster._maintenance.stop()  # expired records stay
    coll = cluster["db"]["c"]
    values: list[Any] = [*range(12), "x", "", b"x", 2.5, NOW, uuid.UUID(int=1), dt.date(2020, 1, 1)]
    others = [None, [1, 2], ["x"], [[1, 2], 3], [], {"b": 1}, True, Decimal(2), -0.0]
    indexes = ["a", [("a", -1)], [("a", 1), ("b", 1)], [("a", -1), ("b", -1)], "b", "b.c"]
    old = NOW - dt.timedelta(days=1)
    projections = [None, ["b"], {"a": False}, {"_id": False, "b": True}, {"b.c": True}]
    coll.create_index("a")

    def record() -> dict[str, Any]:
        value = rng.choice(values if rng.random() < 0.9 else others)
        inner: Any = {"c": rng.randrange(5)}
        if not isinstance(value, list) and rng.random() < 0.1:
            inner = [inner, {"c": [7, rng.randrange(5)]}]
        return {"_id": rng.random(), "a": value, "b": inner, "t": rng.choice([NOW, NOW, old])}

    def look(coll: Any) -> None:
        asked: list[Any] = [{"a": value} for value in rng.sample([*values, *others], 6)]
        asked += [F.a == value for value in rng.sample(values, 6)]
        asked += [{"a": literal(value)} for value in rng.sample([*values, *others], 6)]
        asked += [{"b.c": rng.randrange(8)}, {"b": {"c": rng.randrange(5)}}]
        for spec in asked:
            only = rng.choice(projections)
            found = coll.find_one(spec, only)
            assert found == next(iter(coll.find(spec, only).batch_size(7)), None)

    for _ in range(60):
        do = rng.random()
        if do < 0.5:
            coll.insert_many([record() for _ in range(rng.randrange(1, 9))])
        elif do < 0.7:
            coll.delete_many({"a": rng.choice(values)})
        elif do < 0.75:
            coll.update_many({"a": rng.choice(values)}, {"$set": {"a": rng.choice(values)}})
        elif do < 0.8:
            coll.create_index(rng.choice(indexes))
        elif do < 0.85:
            for name in rng.sample([i["name"] for i in coll.list_indexes()], 1):
                if name != "_id_":
                    coll.drop_index(name)
        elif do < 0.87:
            coll.delete_many({})
        elif do < 0.89:
            coll.create_index("t", expire_after="1h")
        elif do < 0.95:
            with cluster.transaction() as txn:
                mine = txn["db"]["c"]
                mine.insert_many([record() for _ in range(3)])
                look(mine)
                mine.delete_many({"a": rng.choice(values)})
                look(mine)
                if rng.random() < 0.5:
                    txn.rollback()
        else:
            coll.drop()
            coll.create_index("a")
        look(coll)
    assert quick.count(True) > 100
    assert quick.count(False) > 0


@pytest.mark.sync_only
def test_the_way_to_one_value_is_the_planner_s(
    cluster: senorita.Cluster, quick: list[bool], caplog: pytest.LogCaptureFixture
) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many([{"_id": n, "a": n // 2} for n in range(20)])
    coll.create_index("a")
    cluster._metrics._threshold = 0
    coll.find_one({"a": 1})  # finds the way
    assert quick == []
    for spec in ({"a": 1}, {"a": 100}, {"_id": 1}, {"_id": 100}):
        caplog.clear()
        coll.find_one(spec)
        coll.find_one(spec, hint="a_1" if "a" in spec else "_id_")  # the usual way
        one, usual = [
            {k: v for k, v in r.senorita.items() if k != "ms"}  # type: ignore[attr-defined]
            for r in caplog.records
        ]
        assert one == usual
    assert quick == [True, True]
    assert cluster.metrics()["operations"]["find"]["count"] == 9


def test_the_way_to_one_value_has_the_limits_of_others(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(collection, "_LOOKS", 5)
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many([{"_id": n, "a": 1} for n in range(20)])
    assert coll.find_one({"a": 1}) == coll.find_one({"a": 1}) == {"_id": 0, "a": 1}
    with pytest.raises(senorita.ResourceLimitExceeded):
        coll.find_one({"a": 1}, timeout=1e-9)
    with pytest.raises(ValidationError, match="projection"):
        coll.find_one({"a": 1}, {"a": True, "b": False})
    with pytest.raises(ValidationError) as quick:
        coll.find_one({"a": "\ud800"}, {"a": True, "b": False})
    with pytest.raises(ValidationError) as usual:
        coll.find({"a": "\ud800"}, {"a": True, "b": False}).to_list()
    assert str(quick.value) == str(usual.value)
    errors = cluster.metrics()["operations"]["find"]["errors"]
    assert errors == 1


@pytest.mark.sync_only
def test_a_way_to_one_value_that_is_out_of_date(cluster: senorita.Cluster) -> None:
    """Somebody changes the indexes after it was looked up."""
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many([{"_id": n, "a": n} for n in range(10)])
    assert coll.find_one({"a": 5}) == {"_id": 5, "a": 5}
    place = cluster._plans.place(coll._catalog_key, "a")
    assert place is not None

    def ask() -> Any:
        return coll._find_by_key({"a": 5}, "a", 5, None, None, "dict", place)

    assert ask() == (True, {"_id": 5, "a": 5})
    assert coll.find_one({"a": 5}) == {"_id": 5, "a": 5}
    coll.drop_index("a_1")
    assert ask() == (False, None)
    coll.create_index("a")
    assert ask() == (False, None)
    assert coll.find_one({"a": 5}) == {"_id": 5, "a": 5}
    coll.drop()
    assert ask() == (False, None)
    assert cluster.metrics()["operations"]["find"]["count"] == 4


@pytest.mark.sync_only
def test_the_way_to_one_value_with_a_key_that_is_news(
    cluster: senorita.Cluster, quick: list[bool]
) -> None:
    coll = cluster["db"].create_collection("c", key="name")
    coll.create_index("a")
    coll.insert_one({"name": "x", "a": 1, "b": 2})
    assert coll.find_one({"a": 1}, ["b"]) == {"name": "x", "b": 2}
    other = Collection(cluster["db"], "c")  # it has not seen the collection yet
    assert other._key == "_id"
    for _ in range(2):
        assert other.find_one({"a": 1}, ["b"]) == {"name": "x", "b": 2}
    assert quick == [False, True]


@pytest.mark.sync_only
def test_the_entries_of_deleted_records_are_not_the_end(
    cluster: senorita.Cluster, quick: list[bool]
) -> None:
    """An index can have many of them as long as an older snapshot is open."""
    coll = cluster["db"]["c"]
    coll.create_index("a")
    coll.insert_many([{"_id": n, "a": 1} for n in range(1000)])
    with coll.find() as cursor:
        next(cursor)
        coll.delete_many(F._id < 999)
        for _ in range(3):
            assert coll.find_one({"a": 1}) == {"_id": 999, "a": 1}
        assert coll.find_one({"a": 2}) is None
    assert quick == [cluster._engine.name == "memory"] * 2 + [True]


@pytest.mark.sync_only
def test_the_first_match_is_the_one_of_the_usual_way(
    cluster: senorita.Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_planner, "_LOOKS", 100)
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    coll.insert_many(
        {"_id": n, "a": n // 300, "b": n, "t": NOW - dt.timedelta(hours=n % 3), "l": [{"x": n}]}
        for n in range(1500)
    )
    conditions = [
        {"b": 0},
        {"b": 1499},  # far from the beginning
        {"b": 1500},
        {"a": 3},
        {"a": 9},
        {"a": 3, "b": 1170},
        {"a": 3, "b": 1},
        {"a": trusted({"$gte": 2}), "b": trusted({"$gt": 1050})},
        {"l": trusted({"$elemMatch": {"x": 510}})},  # Python decides
        {"a": 1, "l": trusted({"$elemMatch": {"x": 510}})},
        {"a": trusted({"$in": [2, 3]}), "b": 901},
        {},
    ]
    for step in ("no index", "an index", "some are expired"):
        if step == "an index":
            coll.create_index("a")
        elif step == "some are expired":
            coll.create_index("t", expire_after="30m")
        sorts: list[Any] = [None, "_id", ("_id", -1), "a", ("a", -1)]
        for spec, sort in itertools.product(conditions, sorts):
            what = (step, spec, sort)

            def ask(batch: int, after: str | None = None) -> tuple[list[Any], Any, str | None]:
                """The first match, the work for it, and where it is."""
                cluster._plans.clear()  # a plan that took long is not used again
                cursor = coll.find(spec, sort=sort, limit=1, after=after)  # noqa: B023
                if batch:
                    cursor.batch_size(batch)
                found = cursor.to_list()
                stats = cursor._budget.stats
                assert stats is not None
                [(_, plan)] = cursor._query._plans.values()
                assert plan.runs == 1
                assert plan.seen == max(stats.keys_examined, stats.records_examined)
                return found, stats.to_dict(), cursor.last_token if sort else None  # noqa: B023

            found, work, token = ask(0)
            assert (found, work, token) == ask(64), what
            assert coll.find_one(spec, sort=sort) == (found[0] if found else None), what
            if token is not None:
                following = ask(0, token)
                assert following == ask(64, token), what
                assert following[0] == coll.find(spec, sort=sort, skip=1, limit=1).to_list(), what
        with pytest.raises(senorita.ResourceLimitExceeded):
            coll.find_one({"a": 1}, timeout=1e-9)


@pytest.mark.sync_only
def test_operations_leave_no_reference_cycles(cluster: senorita.Cluster) -> None:
    """What only the cycle collector can free costs every query time: the
    bounds of a filter once left 19 objects a query (M6 design, step 4)."""
    cluster._maintenance.stop()
    coll = cluster["db"]["c"]
    coll.create_index("k")
    coll.insert_many([{"_id": i, "k": i % 5} for i in range(50)])
    numbers = itertools.count()
    operations = [
        lambda: coll.find_one({"_id": 3}),
        lambda: coll.find_one({"k": 2}),
        lambda: coll.find_one({"k": next(numbers)}),
        lambda: coll.find({"k": trusted({"$gte": 3})}).sort("k").limit(5).to_list(),
        lambda: coll.count({"k": 1}),
        lambda: coll.update_one({"_id": 3}, {"$inc": {"n": 1}}),
        lambda: coll.update_one({"k": 4}, {"$set": {"m": 1}}),
        lambda: coll.find_one_and_update({"k": 4}, {"$inc": {"n": 1}}),
        lambda: coll.insert_one({"k": 9}),
        lambda: coll.delete_one({"k": 9}),
    ]
    for operation in operations:
        operation()  # the caches fill
    gc.collect()
    gc.disable()
    try:
        for _ in range(20):
            for operation in operations:
                operation()
        left = gc.collect()
    finally:
        gc.enable()
    assert left == 0
