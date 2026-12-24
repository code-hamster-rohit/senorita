"""Filter operators."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import Any

import pytest

import senorita
from senorita._config import Config
from senorita._query import compile_filter, literal, trusted
from senorita.errors import ResourceLimitExceeded, ValidationError

from ._operators import mark

LAX = Config(strict_values=False)
DOCS: list[dict[str, Any]] = [
    {"_id": 1, "name": "ann", "age": 30, "tags": ["a", "b"], "addr": {"city": "Pune"}},
    {"_id": 2, "name": "bob", "age": 25.5, "tags": ["b"], "addr": {"city": "Goa"}, "vip": True},
    {"_id": 3, "name": "cy", "age": "unknown", "tags": [], "items": [{"sku": "x", "qty": 2}]},
    {
        "_id": 4,
        "name": "di",
        "age": None,
        "items": [{"sku": "y", "qty": 5}, {"sku": "x", "qty": 1}],
    },
    {
        "_id": 5,
        "name": "ed",
        "age": Decimal("40"),
        "joined": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
    },
]


def ids(spec: Any) -> list[int]:
    """The matches of ``spec``, with its operators marked and, in lax mode, as they are."""
    strict, lax = compile_filter(mark(spec)), compile_filter(spec, LAX)
    assert [strict(d) for d in DOCS] == [lax(d) for d in DOCS]
    return [d["_id"] for d in DOCS if strict(d)]


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ({}, [1, 2, 3, 4, 5]),
        ({"name": "ann"}, [1]),
        ({"age": 30.0}, [1]),  # numbers compare by value
        ({"age": {"$gt": 26}}, [1, 5]),  # bracketing: "unknown" and None are not numbers
        ({"age": {"$gte": 25.5, "$lt": 40}}, [2, 1][::-1]),
        ({"age": {"$lte": 30}}, [1, 2]),
        ({"age": {"$ne": 30}}, [2, 3, 4, 5]),
        ({"age": {"$in": [30, "unknown"]}}, [1, 3]),
        ({"age": {"$nin": [30, "unknown"]}}, [2, 4, 5]),
        ({"age": None}, [4]),
        ({"vip": None}, [1, 3, 4, 5]),  # null matches missing fields
        ({"vip": {"$exists": True}}, [2]),
        ({"vip": {"$exists": False}}, [1, 3, 4, 5]),
        ({"addr.city": "Goa"}, [2]),
        ({"addr": {"city": "Pune"}}, [1]),  # whole-dict equality
        ({"tags": "b"}, [1, 2]),  # array contains
        ({"tags": ["b"]}, [2]),  # whole-array equality
        ({"tags": {"$all": ["a", "b"]}}, [1]),
        ({"tags": {"$size": 0}}, [3]),
        ({"items.sku": "x"}, [3, 4]),  # path through an array of dicts
        ({"items.0.sku": "y"}, [4]),
        ({"items": {"$elemMatch": {"sku": "x", "qty": {"$gt": 1}}}}, [3]),
        ({"tags": {"$elemMatch": {"$eq": "a"}}}, [1]),
        ({"age": {"$not": {"$gt": 26}}}, [2, 3, 4]),
        ({"$or": [{"name": "ann"}, {"vip": True}]}, [1, 2]),
        ({"$and": [{"tags": "b"}, {"age": {"$lt": 30}}]}, [2]),
        ({"$nor": [{"name": "ann"}, {"age": None}]}, [2, 3, 5]),
        ({"age": {"$type": "string"}}, [3]),
        ({"age": {"$type": ["decimal", "float"]}}, [2, 5]),
        ({"joined": {"$gt": dt.datetime(2025, 1, 1, tzinfo=dt.UTC)}}, [5]),
        ({"name": literal({"$ne": ""})}, []),  # injection attempt stays a plain value
        ({"tags": {"$all": []}}, []),
    ],
)
def test_operators(spec: Any, expected: list[int]) -> None:
    assert ids(spec) == sorted(expected)


@pytest.mark.parametrize(
    ("spec", "doc", "matches"),
    [
        # $elemMatch with operators tests each element as one value: an element
        # that is itself an array is not searched (as in MongoDB).
        ({"a": {"$elemMatch": {"$eq": 2}}}, {"a": [[1, 2]]}, False),
        ({"a": {"$elemMatch": {"$gt": 1, "$lt": 3}}}, {"a": [[1, 2], 3]}, False),
        ({"a": {"$elemMatch": {"$eq": [1, 2]}}}, {"a": [[1, 2]]}, True),
        ({"a": {"$elemMatch": {"$size": 2}}}, {"a": [[1, 2]]}, True),
        ({"a": {"$elemMatch": {"$elemMatch": {"$eq": 2}}}}, {"a": [[1, 2]]}, True),
        ({"a": {"$elemMatch": {"$gte": 80, "$lt": 85}}}, {"a": [82, 85, 88]}, True),
        # Plain comparisons look one level into arrays, no deeper.
        ({"a": 2}, {"a": [[1, 2]]}, False),
        ({"a": {"$gt": 1}}, {"a": [[1, 2]]}, False),
        # Paths inside the document form still look into arrays.
        ({"a": {"$elemMatch": {"b": 1}}}, {"a": [{"b": [1, 2]}]}, True),
        ({"a": {"$elemMatch": {"$elemMatch": {"b": 1}}}}, {"a": [[{"b": [1, 2]}]]}, True),
        # $and, $or and $nor inside $elemMatch are about each element's fields.
        ({"a": {"$elemMatch": {"$or": [{"b": 1}, {"c": 1}]}}}, {"a": [{"c": 1}]}, True),
        ({"a": {"$elemMatch": {"$or": [{"b": 1}, {"c": 1}]}}}, {"a": [{"d": 1}]}, False),
        ({"a": {"$elemMatch": {"$nor": [{"b": 1}], "c": 1}}}, {"a": [{"c": 1}]}, True),
        ({"a": {"$elemMatch": {"$nor": [{"b": 1}], "c": 1}}}, {"a": [{"c": 1, "b": 1}]}, False),
        # MongoDB's $type names work too.
        ({"a": {"$type": "array"}}, {"a": [1]}, True),
        ({"a": {"$type": "object"}}, {"a": {"b": 1}}, True),
        ({"a": {"$type": "double"}}, {"a": 1.5}, True),
        ({"a": {"$type": "long"}}, {"a": 7}, True),
        ({"a": {"$type": "binData"}}, {"a": b"x"}, True),
    ],
)
def test_array_and_type_semantics_follow_mongodb(spec: Any, doc: Any, matches: bool) -> None:
    assert compile_filter(mark(spec))(doc) is matches
    assert compile_filter(spec, LAX)(doc) is matches


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ("not a dict", "put a t before the quotes"),
        (5, "must be a dict"),
        ({"a": {"$gt": 1, "b": 2}}, "cannot mix"),
        ({"a": {"$bogus": 1}}, "unknown operator"),
        ({"$where": "this.a > 1"}, "never runs code"),
        ({"a": {"$text": "x"}}, "not supported yet"),
        ({"$or": []}, "non-empty list"),
        ({"a": {"$in": 5}}, "needs a list"),
        ({"a": {"$size": -1}}, "non-negative"),
        ({"a": {"$type": "spaceship"}}, "unknown \\$type"),
        ({"a": {"$not": 5}}, "operator dict"),
        ({"a..b": 1}, "invalid field path"),
        ({"a": {"$exists": "yes"}}, "true or false"),
        ({"a": {"$elemMatch": 5}}, "\\$elemMatch needs"),
        ({"a": {"$elemMatch": {}}}, "\\$elemMatch needs"),
        ({"$and": [None]}, "must be a dict"),
        ({1: 2}, "must be str"),
    ],
)
def test_invalid_filters(spec: Any, message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        compile_filter(mark(spec))
    with pytest.raises(ValidationError, match=message):
        compile_filter(spec, LAX)


@pytest.mark.parametrize(
    "wrap",
    [
        lambda spec: {"$and": [spec]},
        lambda spec: {"a": {"$elemMatch": spec}},
        lambda spec: {"a": {"$not": {"$elemMatch": spec}}},
    ],
)
def test_filter_depth_limit(wrap: Any) -> None:
    spec: dict[str, Any] = {"a": 1}
    for _ in range(150):
        spec = wrap(spec)
    with pytest.raises(ResourceLimitExceeded):
        compile_filter(mark(spec))
    with pytest.raises(ResourceLimitExceeded):
        compile_filter(spec, LAX)


def test_operators_cannot_nest_without_end() -> None:
    for op in ("$not", "$elemMatch"):
        ops: Any = {"$gt": 1}
        for _ in range(150):
            ops = {op: ops}
        with pytest.raises(ResourceLimitExceeded):
            compile_filter({"a": ops}, LAX)


def test_naive_datetime_in_query_follows_policy() -> None:
    with pytest.raises(ValidationError):
        compile_filter({"t": dt.datetime(2026, 1, 1)})
    pred = compile_filter({"t": dt.datetime(2026, 1, 1)}, Config(naive_datetime="utc"))
    assert pred({"t": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)})


def test_operator_injection_is_refused(coll: senorita.Collection) -> None:
    # A login-style lookup: user name plus an invite code supplied by the client.
    # (test_injection.py tries many more.)
    coll.insert_one({"user": "ann", "invite_code": "example-code"})
    attacker_input: Any = {"$ne": ""}
    with pytest.raises(ValidationError, match="refused in a plain dict"):
        coll.find_one({"user": "ann", "invite_code": attacker_input})
    # Code that means the operator says so:
    assert coll.find_one({"user": "ann", "invite_code": trusted({"$ne": ""})}) is not None
    # literal() makes the input a plain value, which no record holds:
    assert coll.find_one({"user": "ann", "invite_code": literal(attacker_input)}) is None


def test_count_follows_the_datetime_policy_on_a_missing_collection() -> None:
    with senorita.open_cluster(naive_datetime="utc") as cluster:
        assert cluster["db"]["none"].count({"t": dt.datetime(2026, 1, 1)}) == 0
