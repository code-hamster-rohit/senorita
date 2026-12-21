"""Update operators, applied directly to records."""

from __future__ import annotations

import copy
import datetime as dt
from decimal import Decimal
from typing import Any

import pytest

from senorita._config import Config
from senorita._query import compile_update
from senorita.errors import ValidationError

from ._operators import mark_update

LAX = Config(strict_values=False)


def apply(doc: dict[str, Any], spec: Any, *, insert: bool = False) -> dict[str, Any]:
    """``spec`` with its operators marked and, in lax mode, as they are: both must agree."""
    lax = copy.deepcopy(doc)
    compile_update(mark_update(spec))(doc, insert)
    compile_update(spec, LAX)(lax, insert)
    assert lax == doc or "$currentDate" in spec
    return doc


@pytest.mark.parametrize(
    ("doc", "spec", "expected"),
    [
        ({"a": 1}, {"$set": {"b": 2}}, {"a": 1, "b": 2}),
        ({"a": 1}, {"$set": {"x.y.z": 1}}, {"a": 1, "x": {"y": {"z": 1}}}),
        ({"l": [1, 2]}, {"$set": {"l.1": 9}}, {"l": [1, 9]}),
        ({"l": [1]}, {"$set": {"l.3": 9}}, {"l": [1, None, None, 9]}),
        ({"a": 1, "b": 2}, {"$unset": {"a": ""}}, {"b": 2}),
        ({"a": 1}, {"$unset": {"missing.deep": ""}}, {"a": 1}),
        ({"a": 1}, {"$inc": {"a": 2, "n": 5}}, {"a": 3, "n": 5}),
        ({"a": 1.5}, {"$inc": {"a": -1}}, {"a": 0.5}),
        ({"a": Decimal("1.1")}, {"$inc": {"a": 1}}, {"a": Decimal("2.1")}),
        ({"a": 3}, {"$mul": {"a": 2, "m": 4}}, {"a": 6, "m": 0}),
        ({"a": 5}, {"$min": {"a": 3}}, {"a": 3}),
        ({"a": 5}, {"$min": {"a": 9}}, {"a": 5}),
        ({"a": 5}, {"$max": {"a": 9, "b": 1}}, {"a": 9, "b": 1}),
        ({"a": 1, "b": 2}, {"$rename": {"a": "c"}}, {"b": 2, "c": 1}),
        ({}, {"$push": {"l": 1}}, {"l": [1]}),
        ({"l": [1]}, {"$push": {"l": {"$each": [2, 3]}}}, {"l": [1, 2, 3]}),
        ({"l": [1, 4]}, {"$push": {"l": {"$each": [2, 3], "$position": 1}}}, {"l": [1, 2, 3, 4]}),
        ({"l": [1, 2]}, {"$push": {"l": {"$each": [3], "$slice": -2}}}, {"l": [2, 3]}),
        ({"l": [1, 2]}, {"$addToSet": {"l": 2}}, {"l": [1, 2]}),
        ({"l": [1]}, {"$addToSet": {"l": {"$each": [1, 2, 2.0, 3]}}}, {"l": [1, 2, 3]}),
        ({"l": [1, 2, 1, 3]}, {"$pull": {"l": 1}}, {"l": [2, 3]}),
        ({"l": [1, 5, 9]}, {"$pull": {"l": {"$gte": 5}}}, {"l": [1]}),
        ({"l": [{"k": 1}, {"k": 2}]}, {"$pull": {"l": {"k": 2}}}, {"l": [{"k": 1}]}),
        ({"l": [{"k": 1}, {"k": 2}]}, {"$pull": {"l": {"k": {"$gt": 1}}}}, {"l": [{"k": 1}]}),
        ({"l": [1, {"k": 1}, {}]}, {"$pull": {"l": {}}}, {"l": [1]}),  # as in MongoDB
        ({"l": [1, 2, 3]}, {"$pop": {"l": 1}}, {"l": [1, 2]}),
        ({"l": [1, 2, 3]}, {"$pop": {"l": -1}}, {"l": [2, 3]}),
    ],
)
def test_operators(doc: dict[str, Any], spec: Any, expected: dict[str, Any]) -> None:
    assert apply(doc, spec) == expected


def test_set_on_insert_only_on_insert() -> None:
    assert apply({}, {"$setOnInsert": {"a": 1}}) == {}
    assert apply({}, {"$setOnInsert": {"a": 1}}, insert=True) == {"a": 1}


def test_current_date() -> None:
    doc = apply({}, {"$currentDate": {"at": True}})
    assert isinstance(doc["at"], dt.datetime) and doc["at"].tzinfo == dt.UTC


@pytest.mark.parametrize(
    ("doc", "spec"),
    [
        ({"a": "x"}, {"$inc": {"a": 1}}),
        ({"a": 1}, {"$set": {"a.b": 1}}),
        ({"a": 1}, {"$push": {"a": 1}}),
        ({"a": 1}, {"$pull": {"a": 1}}),
        ({"a": 1}, {"$pop": {"a": 1}}),
    ],
)
def test_type_errors_at_apply_time(doc: dict[str, Any], spec: Any) -> None:
    with pytest.raises(ValidationError):
        apply(doc, spec)


@pytest.mark.parametrize(
    "spec",
    [
        {},
        {"a": 1},
        {"$bogus": {"a": 1}},
        {"$set": {}},
        {"$set": 5},
        {"$set": {"_id": 1}},
        {"$set": {"a": 1}, "$unset": {"a": ""}},
        {"$set": {"a": 1, "a.b": 2}},
        {"$rename": {"a": "b"}, "$set": {"b": 1}},
        {"$inc": {"a": "1"}},
        {"$inc": {"a": True}},
        {"$pop": {"a": 2}},
        {"$push": {"a": {"$each": 1}}},
        {"$addToSet": {"a": {"$each": [1], "$slice": 1}}},
        {"$currentDate": {"a": "now"}},
    ],
)
def test_invalid_updates(spec: Any) -> None:
    with pytest.raises(ValidationError):
        compile_update(mark_update(spec))
    with pytest.raises(ValidationError):
        compile_update(spec, LAX)
