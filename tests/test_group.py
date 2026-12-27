"""Grouping and adding up stored records without decoding them (M7 design, step 10).

The Python code for ``$group`` and for the words (``sum()``, ``group()`` and so on) is
the reference: a grouper says exactly what that code says, or it gives up and leaves
all of it to that code. So each query here runs both ways.
"""

from __future__ import annotations

import datetime as dt
import decimal
import itertools
import math
import re
import uuid
from collections.abc import Callable, Iterator
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import F, ResourceLimitExceeded, ValidationError, _core, literal, trusted
from senorita._client import _planner, selection
from senorita._client.cursor import Cursor
from senorita._codec import decode_record, encode_record
from senorita._config import Config
from senorita._keys import encode_key
from senorita._query import aggregate
from senorita._query.aggregate import compile_stages
from senorita._query.limits import Budget
from senorita._query.totals import Total, exact_digits, is_number

from ._clusters import RECORDS

GIVEN = Cursor._given


def outcome(ask: Callable[..., Any], *args: Any) -> str:
    """The result as Python writes it, which tells 1 from 1.0 and from True, and one
    zero from the other. Or the error."""
    try:
        found = ask(*args)
    except senorita.SenoritaError as exc:
        return f"{type(exc).__name__}: {exc}"
    if isinstance(found, dict):  # found[math.nan] needs this very object
        names = itertools.chain.from_iterable(k if type(k) is tuple else (k,) for k in found)
        return f"{found} {[name is math.nan for name in names]}"
    return repr(found)


def both(ask: Callable[..., Any], *args: Any) -> tuple[str, bool]:
    """What ``ask(*args)`` says, which must be the same without groupers, and whether
    one found it out."""
    answers: list[bool] = []

    def note(self: Cursor, grouper: _core.Grouper) -> bool:
        answers.append(GIVEN(self, grouper))
        return answers[-1]

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(Cursor, "_given", note)
        quick = outcome(ask, *args)
        patch.setattr(Cursor, "_given", lambda self, grouper: False)
        assert outcome(ask, *args) == quick
    return quick, answers == [True]


@pytest.fixture(scope="module")
def fresh() -> Iterator[Callable[[list[dict[str, Any]]], senorita.Collection]]:
    """Makes a collection of some records, in memory."""
    names = (f"c{n}" for n in itertools.count())
    with senorita.open_cluster(config=Config()) as cluster:
        last: list[senorita.Collection] = []

        def make(records: list[dict[str, Any]]) -> senorita.Collection:
            if last:
                last.pop().drop()
            coll = cluster["db"][next(names)]
            coll.insert_many([{"_id": i, **record} for i, record in enumerate(records)])
            last.append(coll)
            return coll

        yield make


# --- records and pipelines at random --------------------------------------------------------

INTS = st.integers(-3, 3) | st.sampled_from([2**53 + 1, 2**63 - 1, -(2**63)])
FLOATS = st.floats() | st.sampled_from(
    [0.0, -0.0, 0.1, 0.5, 1.0, 1e16, 1e308, -1e308, float("inf"), float("nan")]
)
DECIMALS = st.sampled_from(
    [Decimal(d) for d in ("0", "1", "1.0", "0.10", "2.50", "-2.5", "1E+5", "1E-7", "0E+3")]
)
ODD = st.sampled_from(
    [
        *(2**63, 2**130, -(2**127), Decimal("-0"), Decimal("NaN"), Decimal("Infinity")),
        *(Decimal("9" * 28), Decimal("0.1234567890123456789012345678901234"), Decimal("1E+600")),
    ]
)
#: What the numbers of one example are: with all kinds in each, a grouper would give up
#: nearly every time.
KINDS = [INTS, FLOATS, INTS | FLOATS, INTS | DECIMALS, INTS | FLOATS | DECIMALS | ODD]
TEXTS = st.sampled_from(["", "a", "b", "a\x00", "é"])
OTHERS = st.sampled_from(
    [
        *(None, True, False, b"", b"a", dt.date(2026, 12, 26)),
        dt.datetime(2026, 12, 26, 12, tzinfo=dt.UTC),
        uuid.UUID(int=5),
    ]
)


@st.composite
def records(draw: st.DrawFn, tidy: bool = False) -> list[dict[str, Any]]:
    numbers = draw(st.sampled_from(KINDS))
    number = numbers if tidy else numbers | st.none()
    part = st.fixed_dictionaries({}, optional={"a": number, "s": TEXTS})
    anything = numbers | TEXTS | OTHERS
    deep = st.just([[1, 2], [{"a": 1}], {"a": [2, 3]}])
    lists = st.lists(anything, max_size=3) | st.lists(part, max_size=3) | deep
    record = st.fixed_dictionaries(
        {},
        optional={
            "a": number,
            "b": number,
            "s": TEXTS,
            "v": anything if tidy else anything | part | lists,
            "d": st.fixed_dictionaries({}, optional={"a": number, "s": TEXTS, "x": part}),
            "l": lists if tidy else lists | anything,
        },
    )
    return draw(st.lists(record, max_size=7))


numbers_in = st.sampled_from(["$a", "$b", "$d.a", "$d.x.a", "$$ROOT.a", "$missing", 1, 2, 0.5, 3])
values_in = st.sampled_from(
    [
        *("$a", "$s", "$v", "$l", "$d", "$d.s", "$l.a", "$v.a", "$v.0", "$missing", "$$ROOT"),
        *("text", "", None, True, 1, 1.5, literal("$a"), {"$literal": "$s"}, {}, []),
    ]
)


def computed(inner: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    two = st.lists(inner, min_size=2, max_size=2)
    some = st.lists(inner, max_size=3)
    return st.one_of(
        st.builds(
            lambda op, args: {op: args},
            st.sampled_from(["$subtract", "$divide", "$mod", "$ifNull"]),
            two,
        ),
        st.builds(lambda op, args: {op: args}, st.sampled_from(["$add", "$multiply"]), some),
        st.builds(lambda arg: {"$abs": arg}, inner),
    )


def decided(inner: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    two = st.lists(inner, min_size=2, max_size=2)
    three = st.lists(inner, min_size=3, max_size=3)
    return st.one_of(
        st.builds(
            lambda op, args: {op: args},
            st.sampled_from(["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$ifNull"]),
            two,
        ),
        st.builds(lambda op, args: {op: args}, st.sampled_from(["$and", "$or"]), st.lists(inner)),
        st.builds(lambda arg: {"$not": [arg]}, inner),
        st.builds(lambda args: {"$cond": args}, three),
        st.builds(lambda a: {"$cond": {"if": a[0], "then": a[1], "else": a[2]}}, three),
        st.builds(lambda a: {"x": a[0], "b": a[1], "a": a[2]}, three),
        st.lists(inner, max_size=3),
        st.sampled_from([{"$size": "$l"}, {"$toLower": "$s"}]),
    )


sums = st.recursive(numbers_in, computed, max_leaves=4)
values = st.recursive(values_in | sums, decided, max_leaves=5)


@st.composite
def groups(draw: st.DrawFn) -> dict[str, Any]:
    group = {"_id": draw(st.sampled_from([None, "$s", "$a", {"s": "$s", "a": "$a"}]) | values)}
    for name in draw(st.sampled_from(["", "x", "xy", "xyz"])):
        op = draw(st.sampled_from([*aggregate._ACCUMULATORS]))
        if op == "$count":
            arg: Any = {}
        else:
            arg = draw(sums if op in ("$sum", "$avg") else values)
        group[name] = {op: arg}
    return {"$group": group}


unwinds = st.sampled_from(
    [
        *("$l", "$v", "$d.a", "$d.x", "$missing"),
        {"path": "$l", "preserveNullAndEmptyArrays": True},
        {"path": "$l", "includeArrayIndex": "a"},
    ]
)


@given(records(), st.none() | unwinds, groups())
def test_a_pipeline(
    fresh: Callable[..., senorita.Collection], docs: Any, unwind: Any, group: Any
) -> None:
    pipeline = [group] if unwind is None else [{"$unwind": unwind}, group]
    both(lambda: fresh(docs).aggregate(pipeline).to_list())


paths = st.sampled_from(["a", "b", "s", "v", "d", "d.a", "d.x.a", "l", "l.a", "l.0", "missing"])
WORDS = ["sum", "average", "min", "max", "distinct"]


@given(records(tidy=True), st.lists(paths, max_size=3), st.sampled_from(["count", *WORDS]), paths)
def test_a_word(
    fresh: Callable[..., senorita.Collection], docs: Any, by: list[str], word: str, field: str
) -> None:
    some: Any = fresh(docs)
    if by:
        some = some.group(*by)
    ask = some.count if word == "count" else lambda: getattr(some, word)(field)
    both(ask)


# --- what is usual is not left to Python ------------------------------------------------------

SALES: list[dict[str, Any]] = [
    {
        "_id": i,
        "city": ["Pune", "Goa", "Agra", None][i % 4],
        "status": ["paid", "new", "sent"][i % 3],
        "total": [10, 2.5, 7, 0.1, 12][i % 5],
        "price": Decimal(i * 7 % 50) / 4,
        "at": dt.datetime(2026, 1 + i % 12, 1, tzinfo=dt.UTC),
        "tags": ["a", "b", "c"][: i % 4],
        "items": [{"sku": f"p{i % 3}", "qty": i % 5, "price": 1.5}, {"sku": "p9", "qty": 1}],
        "customer": {"id": i % 6, "name": f"user{i % 6}"},
    }
    for i in range(60)
]
del SALES[7]["city"]

PIPELINES: dict[str, list[dict[str, Any]]] = {
    "count": [{"$group": {"_id": "$city", "n": {"$sum": 1}}}],
    "all": [{"$group": {"_id": None, "n": {"$count": {}}, "sum": {"$sum": "$total"}}}],
    "average": [{"$group": {"_id": "$city", "a": {"$avg": "$total"}, "b": {"$avg": "$n"}}}],
    "decimals": [{"$group": {"_id": "$city", "a": {"$avg": "$price"}, "s": {"$sum": "$price"}}}],
    "two": [{"$group": {"_id": {"c": "$city", "s": "$status"}, "n": {"$max": "$at"}}}],
    "first": [
        {"$group": {"_id": "$customer.id", "f": {"$first": "$$ROOT"}, "l": {"$last": "$at"}}}
    ],
    "push": [{"$group": {"_id": "$status", "ids": {"$push": {"id": "$_id", "c": "$city"}}}}],
    "set": [{"$group": {"_id": "$status", "cities": {"$addToSet": "$city"}}}],
    "computed": [
        {"$group": {"_id": "$city", "s": {"$sum": {"$multiply": ["$total", 2, "$customer.id"]}}}}
    ],
    "if": [
        {
            "$group": {
                "_id": {"$gte": ["$total", 5]},
                "paid": {"$sum": {"$cond": [{"$eq": ["$status", "paid"]}, 1, 0]}},
            }
        }
    ],
    "tags": [{"$unwind": "$tags"}, {"$group": {"_id": "$tags", "n": {"$sum": 1}}}],
    "items": [
        {"$unwind": "$items"},
        {
            "$group": {
                "_id": "$items.sku",
                "n": {"$sum": "$items.qty"},
                "s": {"$sum": {"$multiply": ["$items.qty", "$items.price"]}},
                "cities": {"$addToSet": "$city"},
            }
        },
        {"$sort": {"n": -1, "_id": 1}},
        {"$limit": 3},
    ],
}


@pytest.fixture
def sales(cluster: senorita.Cluster) -> senorita.Collection:
    coll = cluster["shop"]["sales"]
    coll.insert_many(SALES)
    return coll


@pytest.mark.parametrize("name", list(PIPELINES))
def test_usual_pipelines(sales: senorita.Collection, name: str) -> None:
    pipeline = PIPELINES[name]
    assert both(lambda: sales.aggregate(pipeline).to_list())[1]
    assert both(lambda: sales.aggregate([{"$match": F.total > 2}, *pipeline]).to_list())[1]
    assert both(lambda: sales.aggregate([{"$sort": {"_id": -1}}, *pipeline]).to_list())[1]


def test_usual_words(sales: senorita.Collection) -> None:
    some = sales.where(t"total > 2")
    for records in (sales, some, some.sort("city")):
        for word in WORDS:
            assert both(getattr(records, word), "total")[1]
            assert both(getattr(records.group("city", "tags"), word), "total")[1]
        assert both(records.group("customer.id").count)[1]
        assert both(records.distinct, "items.sku")[1]
        assert both(records.min, "tags")[1]


@pytest.mark.parametrize(
    "ready",
    [
        lambda c: c.create_index("city"),
        lambda c: c.create_index([("status", 1), ("total", -1)]),
        lambda c: c.create_index("tags"),  # one record several times
        lambda c: c.create_index("at", expire_after="30d"),
        lambda c: c.create_index("at", expire_after="100000d"),
    ],
    ids=["index", "two fields", "lists", "expired", "expiring"],
)
def test_with_indexes(sales: senorita.Collection, ready: Callable[[Any], Any]) -> None:
    ready(sales)
    pipeline = PIPELINES["count"]
    for match in (
        {},
        {"_id": 3},
        {"_id": trusted({"$in": [1, 2, 3, 5, 7, 8, 1000]})},
        {"city": "Pune"},
        {"status": "paid", "total": trusted({"$gt": 1})},
        {"tags": trusted({"$in": ["a", "b"]})},
        {"items.sku": "p1"},  # a way through a list: Python decides
        {"items": trusted({"$elemMatch": {"sku": "p1", "qty": 2}})},
        {"nothing": "like it"},
    ):
        assert both(lambda m=match: sales.aggregate([{"$match": m}, *pipeline]).to_list())[1]
        for order in ({"_id": 1}, {"city": 1}, {"status": -1}, {"total": 1}):
            both(
                lambda m=match, o=order: sales.aggregate(
                    [{"$match": m}, {"$sort": o}, *pipeline]
                ).to_list()
            )


def test_records_that_python_has_to_look_at_keep_their_place(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["mixed"]
    parts = [{"sku": 1}, [{"sku": 2}, {"sku": 1}], {"sku": 2}, [{"sku": 2}], {}]  # lists: Python
    coll.insert_many([{"_id": i, "part": parts[i * i % 5], "g": i % 7} for i in range(3000)])
    group = {"$group": {"_id": "$g", "ids": {"$push": "$_id"}, "last": {"$last": "$_id"}}}
    for order in 1, -1:
        pipeline = [{"$match": {"part.sku": 1}}, {"$sort": {"_id": order}}, group]
        rows, quick = both(lambda p=pipeline: coll.aggregate(p).to_list())
        assert quick and "'_id': 6" in rows and "2999" in rows
    assert both(coll.where(t"part.sku == 1").group("g").max, "_id")[1]


@pytest.mark.sync_only
def test_a_damaged_record_is_an_error(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["damaged"]
    coll.insert_many([{"_id": i, "a": i, "text": "abc"} for i in range(3)])
    raw, key = encode_record({"_id": 1, "a": 1, "text": "abc"}), coll._prepare({"_id": 1}).key
    for bad in (raw.replace(b"abc", b"ab\xff"), raw[:-1]):
        cluster._auto._write(lambda _, batch, bad=bad: batch.put(RECORDS, key, bad))
        for ask in (
            lambda: coll.sum("a"),
            lambda: coll.group("a").count(),
            lambda: coll.aggregate(PIPELINES["all"]).to_list(),
            lambda: coll.aggregate([{"$match": {"a": trusted({"$gte": 0})}}, *PIPELINES["all"]])
            .to_list(),
        ):  # fmt: skip
            assert both(ask)[0].startswith("CorruptionError")


def test_what_a_transaction_has_written(
    cluster: senorita.Cluster, sales: senorita.Collection
) -> None:
    before = both(lambda: sales.group("city").sum("total"))[0]
    with cluster.transaction() as txn:
        inside = txn["shop"]["sales"]
        assert both(lambda: inside.group("city").sum("total")) == (before, True)
        inside.insert_one({"_id": "new", "city": "Pune", "total": 1000})
        inside.delete_many({"city": "Goa"})
        after, quick = both(lambda: inside.group("city").sum("total"))
        assert quick and "'Goa'" in before and "'Goa'" not in after
        assert both(lambda: inside.where(city="Pune").max("total")) == ("1000", True)
        txn.rollback()
    assert both(lambda: sales.group("city").sum("total")) == (before, True)


def test_nothing_to_group(cluster: senorita.Cluster) -> None:
    coll = cluster["shop"]["nothing"]
    for _ in range(2):  # the second time, the collection exists
        assert both(lambda: coll.aggregate(PIPELINES["all"]).to_list()) == ("[]", True)
        assert both(lambda: coll.sum("a")) == ("0", True)
        assert both(lambda: coll.min("a")) == ("None", True)
        assert both(lambda: coll.distinct("a")) == ("[]", True)
        assert both(lambda: coll.group("a").count()) == ("{} []", True)
        assert coll.aggregate([{"$count": "n"}]).to_list() == []
        coll.insert_one({"_id": 1})
        coll.delete_one({"_id": 1})


@pytest.mark.sync_only
def test_what_python_does_itself(sales: senorita.Collection) -> None:
    group = PIPELINES["count"]
    for pipeline in (
        [{"$limit": 5}, *group],
        [{"$skip": 5}, *group],
        [{"$sort": {"total": 1}}, *group],
        [{"$group": {"_id": {"$toLower": "$city"}}}],
        [{"$group": {"_id": "$city", "n": {"$sum": 2**70}}}],
        [{"$group": {"_id": "$city", "n": {"$sum": 2**63}}}],
        [{"$group": {"_id": "$city", "n": {"$sum": -(2**63) - 1}}}],
        [{"$group": {"_id": "$city", "n": {"$push": "\ud800"}}}],
        [{"$group": {"_id": "$city", "n": {"$push": {"\ud800": "$total"}}}}],
        [{"$group": {"_id": "$city", "n": {"$max": dt.date(2026, 1, 1)}}}],
        [{"$unwind": "$items"}, {"$group": {"_id": "$city", "n": {"$push": "$$ROOT"}}}],
        [{"$unwind": "$customer.id"}, {"$group": {"_id": "$customer"}}],
        [{"$unwind": {"path": "$tags", "includeArrayIndex": "i"}}, {"$group": {"_id": "$i"}}],
    ):
        assert not both(lambda p=pipeline: sales.aggregate(p).to_list())[1]
    assert not both(lambda: sales.limit(5).sum("total"))[1]
    with pytest.raises(ValidationError, match="not valid Unicode"):
        sales.aggregate([{"$group": {"_id": {"\ud800": "$city"}}}]).to_list()
    for number in (2**63 - 1, -(2**63)):  # the largest and the smallest that it knows
        pipeline = [{"$group": {"_id": "$city", "n": {"$max": number}}}]
        assert both(lambda p=pipeline: sales.aggregate(p).to_list())[1]


def test_many_groups(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["many"]
    coll.insert_many([{"_id": i, "n": i % 2500} for i in range(5000)])
    rows = coll.aggregate([{"$group": {"_id": "$n", "ids": {"$push": "$_id"}}}]).to_list()
    assert rows == [{"_id": n, "ids": [n, n + 2500]} for n in range(2500)]
    counted = coll.group("n").count()
    assert list(counted.items()) == [(n, 2) for n in range(2500)]


@pytest.mark.sync_only
@pytest.mark.parametrize(
    ("more", "alone"),
    [({}, True), ({"total": Decimal("NaN")}, False), ({"total": Decimal("0.1")}, False)],
    ids=["usual", "gives up", "gives up at the end"],
)
def test_what_it_did(sales: senorita.Collection, more: dict[str, Any], alone: bool) -> None:
    """The log, the advice about indexes and the choice of the next plan go by what a
    query did: the same as without a grouper, also if one tried in vain before."""
    sales.create_index("customer.id")
    sales.insert_one({"_id": 100, "status": "paid", "customer": {"id": 1}, "city": "Pune", **more})
    plans = sales.database.cluster._plans
    pipeline = PIPELINES["all"]
    assert both(lambda: sales.aggregate(pipeline).to_list())[1] is alone
    for match, count in ({"status": "paid"}, 21), ({"customer.id": 1}, 11), ({"_id": 100}, 1):
        found = []
        for way in (GIVEN, lambda self, grouper: False):
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(Cursor, "_given", way)
                plans.clear()
                cursor = sales.aggregate([{"$match": match}, *pipeline])
                cursor.to_list()
                [(_, plan)] = cursor._find._query._plans.values()
                found.append((cursor._budget.stats.to_dict(), plan.runs, plan.seen))
        assert found[0] == found[1]
        assert found[0][0]["returned"] == count
        assert found[0][1] == 1


@pytest.mark.sync_only
def test_what_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    class Refuses:
        asked = 0

        def take(self, raws: list[bytes]) -> bool:
            self.asked += 1
            return False

    with senorita.open_cluster(config=Config()) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i, "n": i} for i in range(100)])
        monkeypatch.setattr(_planner, "_MOST_LOOKS", 32)  # at a time
        # Python goes through the records again. There is no use in reading on before.
        grouper = Refuses()
        assert not coll.find()._given(grouper)  # type: ignore[arg-type]
        assert grouper.asked == 1
        # For Python, only the fields that the pipeline reads are made.
        for pipeline, fields in {"count": {"city"}, "all": {"total"}}.items():
            assert coll.aggregate(PIPELINES[pipeline])._find._reads == fields


def test_the_time_that_records_take_which_python_decides() -> None:
    """It looks at the clock every few records, not only from part to part."""
    with senorita.open_cluster(config=Config()) as cluster:
        coll = cluster["db"]["c"]
        coll.insert_many([{"_id": i} for i in range(100)])
        cursor = coll.find()
        budget, seen = Budget(10, 1), []

        def slow(doc: dict[str, Any]) -> bool:
            seen.append(doc["_id"])
            budget.deadline = 0  # it was a long look
            return True

        with coll._ctx._read() as view:
            planned = cursor._plan(view, budget)
            assert planned is not None
            plan, tree, *_ = planned
            grouper = _core.Grouper.words([], "count", None, most=1, memory=100, digits=28)
            with pytest.raises(ResourceLimitExceeded, match="time limit"):
                _planner.give_matches(view, tree, plan, slow, grouper, budget)
        assert len(seen) == _planner._CHECK_EVERY


@pytest.mark.sync_only
def test_the_time_that_groups_take(sales: senorita.Collection) -> None:
    cursor = sales.aggregate(PIPELINES["count"])
    assert next(cursor) == {"_id": "Pune", "n": 15}
    cursor._budget.deadline = 0  # who reads them was quick, and they were not
    with pytest.raises(ResourceLimitExceeded, match="time limit"):
        next(cursor)


def test_the_group_of_what_is_no_number(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["odd"]
    coll.insert_many([{"a": a, "b": 1} for a in (math.nan, 1, -math.nan, float("nan"))])
    assert both(coll.group("a").count)[1]
    assert coll.group("a").count()[math.nan] == 3
    assert coll.group("b", "a").count()[1, math.nan] == 3


def test_errors_come_from_python(sales: senorita.Collection) -> None:
    for ask, message in {
        lambda: sales.sum("city"): "adds numbers, but 'city' is of type str",
        lambda: sales.group("customer").count(): "'customer' is of type dict",
        lambda: sales.group("items").count(): "'items' is of type dict",
        lambda: sales.aggregate(
            [{"$group": {"_id": None, "n": {"$sum": {"$divide": [1, "$customer.id"]}}}}]
        ).to_list(): "by zero",
        lambda: sales.aggregate(
            [{"$unwind": "$items.sku"}, {"$group": {"_id": None}}]
        ).to_list(): "has to be unwound first",
    }.items():
        assert message in both(ask)[0]


# --- numbers --------------------------------------------------------------------------------


def grouped(numbers: list[Any], op: str) -> tuple[Any, str | None]:
    """The result of ``op``, or why the grouper gave up."""
    totals = [("n", op, ("field", ("n",)))]
    raws = [encode_record({"n": number}) for number in numbers]
    grouper = _core.Grouper.stage(
        None, ("constant", None), totals, most=10, memory=2**20, digits=exact_digits()
    )
    if grouper.take(raws) and grouper.finish():
        return grouper.rows(0, 1)[0]["n"], None
    return None, grouper.over


NUMBERS: list[Any] = [
    *(0, 1, -1, 3, -7, 2**53, 2**53 + 1, -(2**63), 2**63 - 1),
    *(0.0, -0.0, 0.1, 2.5, -2.5, 1e16, 1e308, -1e308, 5e-324, math.inf, -math.inf, math.nan),
]
VALUES: list[Any] = [
    *NUMBERS,
    *map(Decimal, ("0", "0.00", "1", "-1.50", "2.5", "1E+3", "1E-9", "7" * 27, "3" * 30)),
    *map(Decimal, ("-0", "1E+600", "-2E-499", "NaN", "Infinity")),
    *(2**64, -(2**127), None, ..., True, False, "", "a", "a\x00", "b", b"a"),
    *([], [1], [1, 2], [None], [[1]], {}, {"x": 1}, {"x": None, "a": 2}, {"a": 2, "x": None}),
    *(dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, tzinfo=dt.UTC), uuid.UUID(int=1)),
]


def asked(pipeline: list[dict[str, Any]], docs: list[dict[str, Any]]) -> tuple[str, bool]:
    """What Python says about records, and whether a grouper has an answer, which is the
    same then."""
    raws = [encode_record(doc) for doc in docs]
    budget = Budget(60, 2**30)
    parts = [next(iter(stage.items())) for stage in pipeline]
    stages = compile_stages(parts, Config(), budget, lambda *_: [])
    found: Any = map(decode_record, raws)
    for _, stage in stages.run:
        found = stage(found)
    expected = outcome(list, found)
    assert stages.grouping is not None
    said = stages.grouping.run(lambda grouper: grouper.take(raws) and grouper.finish(), budget)
    if said is not None:
        assert repr(list(said)) == expected, docs
    return expected, said is not None


def evaluated(spec: Any, doc: dict[str, Any]) -> tuple[str, bool]:
    """The same, about an expression."""
    return asked([{"$group": {"_id": spec, "x": {"$push": spec}}}], [doc])


def fields(**values: Any) -> dict[str, Any]:
    """A record. ``...`` stands for a field that is missing."""
    return {name: value for name, value in values.items() if value is not ...}


def fits(text: str) -> bool:
    """Whether there is no whole number in it that needs more than 64 bits."""
    return all(-(2**63) <= int(n) < 2**63 for n in re.findall(r"-?\b\d+\b(?![.e])", text))


TWO = ["$add", "$multiply", "$subtract", "$divide", "$mod", "$ifNull"]
TWO += ["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$and", "$or"]


@pytest.mark.parametrize("op", TWO)
def test_an_operator_with_every_two_values(op: str) -> None:
    left = 0
    for a, b in itertools.product(VALUES, VALUES):
        expected, quick = evaluated({op: ["$a", "$b"]}, fields(a=a, b=b))
        if quick or expected.startswith("ValidationError"):
            continue
        left += 1
        if {type(a), type(b)} <= {int, float}:
            # Python divides great whole numbers itself, and has greater ones.
            assert op == "$divide" or not all(map(fits, (expected, repr(a), repr(b)))), (a, b)
    assert left < len(VALUES) ** 2 / 3


def test_an_operator_with_every_value() -> None:
    for value in VALUES:
        for spec in (
            *("$a", ["$a", 1], {"y": "$a", "x": 1}, {"$abs": "$a"}, {"$not": "$a"}),
            *({"$size": "$a"}, {"$cond": ["$a", 1, 2]}, {"$cond": [True, "$a", 2]}),
            *({"$add": ["$a"]}, {"$multiply": ["$a", 1, 2]}, {"$add": [1, "$a", None]}),
            *({"$eq": [["$a"], [1]]}, {"$gt": [{"x": "$a"}, {"x": 1}]}),
        ):
            expected, quick = evaluated(spec, fields(a=value))
            if not quick and type(value) in (int, float, str, type(None)):
                error = expected.startswith("ValidationError")
                assert error or not (fits(expected) and fits(repr(value))), (spec, value)


#: Some that are equal, some that are not, and what is easily taken for something else.
SOME: list[Any] = [
    *(..., None, 0, -0.0, 1, 1.0, True, False, Decimal(1), Decimal("1.00"), math.nan, 2**53),
    *("", "a", [], [1], [1.0, 1], [True, [1]], [None], {}, {"x": 1}, {"x": 1.0}, {"y": 1}, b"a"),
]


def test_values_that_are_equal_are_one_group() -> None:
    for a, b in itertools.product(SOME, SOME):
        docs = [fields(a=a, b=b), fields(a=b, b=a)]
        for key in ("$a", ["$a"], {"x": "$a"}, {"x": "$a", "y": "$b"}, {"x": ["$a", {"y": "$b"}]}):
            assert asked([{"$group": {"_id": key, "n": {"$sum": 1}}}], docs)[1]


def test_values_that_are_equal_are_one_group_for_the_words(
    fresh: Callable[..., senorita.Collection],
) -> None:
    for a, b in itertools.combinations_with_replacement(SOME, 2):
        coll = fresh([fields(a=a, b=b), fields(a=b, b=a)])
        nested = any(isinstance(x, dict) or x == [True, [1]] for x in (a, b))
        assert both(coll.group("a").count)[1] is not nested  # an error then
        assert both(coll.group("a", "b").count)[1] is not nested
        assert both(coll.group("a").distinct, "b")[1] is not nested


@pytest.mark.parametrize("op", ["$min", "$max", "$first", "$last", "$push", "$addToSet"])
def test_every_three_values(op: str) -> None:
    for values in itertools.product(SOME[:16], repeat=3):
        docs = [fields(a=value) for value in values]
        assert asked([{"$group": {"_id": None, "x": {op: "$a"}}}], docs)[1]


def test_every_value_unwound() -> None:
    group = {"$group": {"_id": "$a", "x": {"$push": {"a": "$a", "x": "$a.x", "id": "$n"}}}}
    for value, keep in itertools.product(VALUES, [False, True]):
        for path, doc in ("$a", fields(a=value, n=1)), ("$a.x", {"a": fields(x=value), "n": 1}):
            unwind = {"path": path, "preserveNullAndEmptyArrays": keep}
            if path == "$a.x":
                group = {"$group": {"_id": "$a.x", "x": {"$push": ["$a.x", "$a.x.x", "$n"]}}}
            expected, quick = asked([{"$unwind": unwind}, group], [doc])
            assert quick or not fits(repr(value)) or type(value) is Decimal, (value, expected)


@pytest.mark.parametrize("op", ["sum", "average"])
def test_every_three_numbers(op: str) -> None:
    decimals = [value for value in VALUES if type(value) is Decimal]
    some = [0, 1, 2**53 + 1, 2**63 - 1, -0.0, 0.1, 1e16, 1e308, math.inf, None, True, *decimals]
    for numbers in itertools.product(some, repeat=3):
        total = Total()
        for number in numbers:
            if is_number(number):
                total.add(number)
        try:
            expected = repr(total.sum() if op == "sum" else total.average())
        except ArithmeticError:
            expected = "error"
        result, over = grouped(list(numbers), op)
        assert repr(result) == expected if over is None else over == "unusual", numbers
        kinds = {type(number) for number in numbers}
        assert over is None or Decimal in kinds, numbers


@pytest.mark.parametrize(
    ("numbers", "total"),
    [
        ([0.1] * 10, 1.0),
        ([1e100, 1.0, -1e100], 1.0),
        ([2**63 - 1] * 3, 3 * (2**63 - 1)),
        ([1, 0.5, "text", None, True], 1.5),
        ([Decimal("1.10"), Decimal("2.2"), 3], Decimal("6.30")),
        ([Decimal("1E+5")], Decimal("100000")),
        ([Decimal(9 * 10**27), Decimal(9 * 10**26)], Decimal(99 * 10**26)),
        ([-0.0], 0.0),
    ],
)
def test_sums(numbers: list[Any], total: Any) -> None:
    result, over = grouped(numbers, "sum")
    assert over is None and repr(result) == repr(total)


@pytest.mark.parametrize(
    "numbers",
    [
        [2**64],
        [Decimal("NaN")],
        [Decimal("-0")],
        [Decimal("1"), 0.5],
        [Decimal(9 * 10**27), Decimal(10**27)],  # 29 digits
        [Decimal("1.0000000000000000000000000001"), 0],
        [Decimal("1E+600")],
    ],
)
def test_sums_that_are_left_to_python(numbers: list[Any]) -> None:
    assert grouped(numbers, "sum") == (None, "unusual")


def test_the_decimal_context_counts(sales: senorita.Collection) -> None:
    def ask() -> Any:
        return sales.aggregate(PIPELINES["decimals"]).to_list()

    exact = both(ask)[0]
    with decimal.localcontext(prec=3):
        rounded, quick = both(ask)
        assert rounded != exact and not quick
    with decimal.localcontext(prec=20):
        assert both(ask)[1]
    for change in (
        {"rounding": decimal.ROUND_FLOOR},
        {"traps": [decimal.Inexact]},
        {"traps": [decimal.Rounded]},
        {"traps": [decimal.Subnormal]},
        {"traps": [decimal.Clamped]},
        {"Emin": -100},
        {"Emax": 100},
        {"clamp": 1},
    ):
        with decimal.localcontext(**change):  # type: ignore[arg-type]
            assert not both(ask)[1]


# --- limits, and what cannot be read ------------------------------------------------------------


def test_too_many_groups(sales: senorita.Collection, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aggregate, "MAX_GROUPS", 5)
    monkeypatch.setattr(selection, "MAX_GROUPS", 5)
    assert both(lambda: len(sales.aggregate(PIPELINES["count"]).to_list())) == ("4", True)
    for ask in (
        lambda: sales.aggregate([{"$group": {"_id": "$customer.id"}}]).to_list(),
        lambda: sales.group("customer.id").count(),
    ):
        with pytest.raises(ResourceLimitExceeded, match="more than 5 groups"):
            ask()
        assert not both(ask)[1]


@pytest.mark.parametrize("op", ["$push", "$addToSet", "$max", "$first", "$last", "$sum"])
def test_too_much_memory(op: str) -> None:
    with senorita.open_cluster(config=Config().with_overrides(sort_memory_limit="4KiB")) as small:
        coll = small["db"]["c"]
        coll.insert_many([{"_id": i, "text": f"{i:050}", "g": i % 50} for i in range(500)])
        by = "$text" if op == "$sum" else "$g"
        with pytest.raises(ResourceLimitExceeded, match="group would hold more than sort_mem"):
            coll.aggregate([{"$group": {"_id": by, "x": {op: "$text"}}}]).to_list()
        for word, ask in {
            r"group\(\)": lambda: coll.group("text").count(),
            r"distinct\(\)": lambda: coll.distinct("text"),
        }.items():
            with pytest.raises(ResourceLimitExceeded, match=f"^{word} would hold more"):
                ask()
        assert coll.group("g").count() == dict.fromkeys(range(50), 10)


@pytest.mark.parametrize(
    ("op", "kept"),
    [
        ("count", 0),
        ("sum", 0),
        ("min", 15),
        ("max", 25),
        ("first", 15 + 1),
        ("last", 25 + 1),
        ("list", 15 + 1 + 25 + 15),
        ("distinct", (15 + 1 + 25) + (13 + 1 + 23)),  # with the key of each
    ],
)
def test_what_counts_as_memory(op: str, kept: int) -> None:
    texts = ["a" * 10, None, "b" * 20, "a" * 10]
    raws = [encode_record({"g": i == 1, "x": text}) for i, text in enumerate(texts)]
    numbers = [encode_record({"g": i == 1, "x": i}) for i in range(4)]
    g, x = ("g",), ("x",)

    def least(words: bool) -> int:
        for memory in itertools.count():
            options: Any = {"most": 2, "memory": memory, "digits": 28}
            if words:
                grouper = _core.Grouper.words([g], op, x, **options)
            else:
                totals = [("x", op, ("field", x))]
                grouper = _core.Grouper.stage(None, ("field", g), totals, **options)
            if grouper.take(numbers if op == "sum" else raws):
                return memory
            assert grouper.over == "memory"
        raise AssertionError

    assert least(words=False) == 2 * (2 * len(encode_key(True, "utc")) + 9) + kept
    assert least(words=True) == 2 * (2 * 1 + 9) + kept  # True is stored in one byte


def test_it_stops_when_its_time_is_over(sales: senorita.Collection) -> None:
    for pipeline in PIPELINES.values():
        with pytest.raises(ResourceLimitExceeded, match="time limit"):
            sales.aggregate(pipeline, timeout=1e-9).to_list()


def test_a_record_that_the_decoder_refuses() -> None:
    raw = encode_record({"n": 1, "text": "abc"})
    for damaged in (raw[:-1], raw + b"\x00", raw.replace(b"abc", b"ab\xff"), b"", b"\x01"):
        with pytest.raises(senorita.SenoritaError):
            decode_record(damaged)
        for grouper in (
            _core.Grouper.stage(None, ("root", None), [], most=9, memory=999, digits=28),
            _core.Grouper.words([("n",)], "count", None, most=9, memory=999, digits=28),
        ):
            assert grouper.take([raw, raw]) and grouper.taken == 2 and grouper.over is None
            assert not grouper.take([raw, damaged, raw])
            assert grouper.over == "unusual" and not grouper.take([raw]) and not grouper.finish()


def test_a_name_that_comes_twice() -> None:
    raw = encode_record({"a": 1, "b": 2, "c": {"x": 1, "y": 2}})
    raw = raw.replace(b"b", b"a").replace(b"y", b"x")  # no encoder writes this
    assert decode_record(raw) == {"a": 2, "c": {"x": 2}}
    key = ("list", [("field", ("a",)), ("field", ("c", "x")), ("field", ("c",))])
    grouper = _core.Grouper.stage(None, key, [], most=9, memory=999, digits=28)
    assert grouper.take([raw]) and grouper.finish()
    assert grouper.rows(0, 1) == [{"_id": [2, 2, {"x": 2}]}]


def test_what_a_grouper_does_not_know() -> None:
    def stage(key: Any, *totals: Any, unwind: Any = None) -> None:
        _core.Grouper.stage(unwind, key, list(totals), most=9, memory=999, digits=28)

    for key, message in {
        ("$bogus", ()): "does not know",
        ("$eq", (("root", None),)): "list",
        ("field", ()): "needs a name",
    }.items():
        with pytest.raises((ValueError, TypeError), match=message):
            stage(key)
    with pytest.raises(ValueError, match="number of arguments"):
        stage(("$eq", [("root", None)]))
    with pytest.raises(ValueError, match="does not know"):
        stage(("root", None), ("x", "median", ("root", None)))
    words = _core.Grouper.words([], "sum", ("a",), most=9, memory=999, digits=28)
    with pytest.raises(ValueError, match="not for"):
        words.rows(0, 1)


# --- the other stages -----------------------------------------------------------------------


stages = st.sampled_from(
    [
        {"$match": {"a": 1}},
        {"$match": {"d.a": trusted({"$exists": True}), "$or": [{"s": "a"}, {"b": 1}]}},
        {"$project": {"a": 1, "d.a": 1}},
        {"$project": {"_id": 0, "x": "$b", "d.y": "$s"}},
        {"$project": {"a": 0, "l.a": 0}},
        {"$project": {"r": "$$ROOT"}},
        {"$addFields": {"d.x.n": "$a", "b": {"$ifNull": ["$s", 0]}}},
        {"$addFields": {"l": "$missing"}},
        {"$unset": ["d.a", "s"]},
        {"$unwind": "$l"},
        {"$unwind": {"path": "$v", "includeArrayIndex": "i", "preserveNullAndEmptyArrays": True}},
        {"$sort": {"d.a": -1, "s": 1, "_id": 1}},
        {"$limit": 4},
        {"$skip": 1},
        {"$count": "n"},
        {"$group": {"_id": "$s", "n": {"$push": "$d"}}},
        {"$group": {"_id": "$a", "n": {"$first": {"$arrayElemAt": ["$l", 0]}}}},
        {"$lookup": {"from": "none", "localField": "d.a", "foreignField": "x", "as": "d.found"}},
    ]
)


@pytest.mark.parametrize(
    ("pipeline", "fields"),
    [
        ([{"$group": {"_id": "$a.b", "n": {"$sum": {"$add": ["$c", "$$ROOT.d.e"]}}}}], {*"acd"}),
        ([{"$group": {"_id": None, "n": {"$sum": 1}}}, {"$match": {"n": 1}}], set()),
        ([{"$group": {"_id": "$a", "n": {"$push": "$$ROOT"}}}], None),
        ([{"$unwind": "$l.x"}, {"$count": "n"}], {"l"}),
        ([{"$match": {"a": 1, "$or": [{"b": 1}, {"c.d": 2}]}}, {"$count": "n"}], {*"abc"}),
        ([{"$match": {"a": 1}}, {"$unwind": "$b"}], None),
        ([{"$project": {"x": "$a.b", "c": 1}}, {"$sort": {"d": 1}}], {"_id", *"xac"}),
        ([{"$project": {"a": 0}}], None),
        ([{"$addFields": {"x.y": "$a"}}, {"$sort": {"s": 1}}, {"$count": "n"}], {*"xas"}),
        ([{"$unwind": "$a"}, {"$addFields": {"x": {"$literal": "$b"}}}, {"$count": "n"}], {*"ax"}),
        ([{"$lookup": {"from": "f", "localField": "a.b", "foreignField": "x", "as": "c.d"}}], None),
    ],
)
def test_the_fields_that_a_pipeline_reads(pipeline: Any, fields: set[str] | None) -> None:
    parts = [next(iter(stage.items())) for stage in pipeline]
    assert compile_stages(parts, Config(), Budget(1, 1), lambda *_: []).reads == fields


@given(records(), st.lists(stages, min_size=1, max_size=4))
def test_pipelines_read_the_fields_that_count(
    fresh: Callable[..., senorita.Collection], docs: Any, pipeline: Any
) -> None:
    """What a pipeline says is the same if each record is decoded whole."""
    whole = [{"_id": i, **decode_record(encode_record(doc))} for i, doc in enumerate(docs)]
    parts = [next(iter(stage.items())) for stage in pipeline]

    def ask() -> Any:
        found: Any = iter(whole)
        budget = Budget(60, 2**30)
        for _, stage in compile_stages(parts, Config(), budget, lambda *_: []).run:
            found = stage(found)
        return list(found)

    assert outcome(lambda: fresh(docs).aggregate(pipeline).to_list()) == outcome(ask)
