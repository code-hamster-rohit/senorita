"""$regex (linear-time) and keyset pagination (both engines)."""

from __future__ import annotations

import base64
import re
import time
from typing import Any

import pytest

import senorita
from senorita import DESC, F, _core, trusted
from senorita._codec import encode_record

from ._operators import mark

# --- $regex -----------------------------------------------------------------------


@pytest.fixture
def names(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many(
        [
            {"_id": 1, "n": "Anna"},
            {"_id": 2, "n": "bob"},
            {"_id": 3, "n": ["x", "annex"]},
            {"_id": 4, "n": 5},
            {"_id": 5, "n": "line1\nAnd more"},
            {"_id": 6},
        ]
    )
    return coll


def ids(cursor: Any) -> list[int]:
    return sorted(d["_id"] for d in cursor)


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ({"$regex": "^an"}, [3]),  # unanchored search; array elements count
        ({"$regex": "^an", "$options": "i"}, [1, 3]),
        ({"$regex": "^And", "$options": "m"}, [5]),  # ^ at each line start
        ({"$regex": "1.And", "$options": "s"}, [5]),  # . matches newline
        ({"$regex": "b o b", "$options": "x"}, [2]),  # whitespace ignored
        ({"$regex": "nn"}, [1, 3]),
        ({"$regex": "5"}, []),  # non-strings never match
        ({"$not": {"$regex": "^an", "$options": "i"}}, [2, 4, 5, 6]),
    ],
)
def test_regex_operator(names: senorita.Collection, spec: Any, expected: list[int]) -> None:
    assert ids(names.find(mark({"n": spec}))) == expected


def test_compiled_python_patterns(names: senorita.Collection) -> None:
    assert ids(names.find({"n": re.compile("B", re.IGNORECASE)})) == [2]
    assert ids(names.find({"n": re.compile("^and", re.I | re.M)})) == [5]


def test_regex_with_other_conditions_and_indexes(names: senorita.Collection) -> None:
    names.create_index("n")
    assert ids(names.find({"n": trusted({"$regex": "^b", "$in": ["bob", "Anna"]})})) == [2]
    assert ids(names.find({"_id": trusted({"$gt": 1}), "n": re.compile("a", re.I)})) == [3, 5]


@pytest.mark.parametrize(
    ("spec", "error", "message"),
    [
        ({"$regex": r"(a)\1"}, senorita.ValidationError, "backreferences"),
        ({"$regex": "(?=a)"}, senorita.ValidationError, "look-around"),
        ({"$regex": "a", "$options": "q"}, senorita.ValidationError, "unknown regex option"),
        ({"$options": "i"}, senorita.ValidationError, "needs a \\$regex"),
        ({"$regex": 5}, senorita.ValidationError, "string pattern"),
        ({"$regex": "a" * 5000}, senorita.ResourceLimitExceeded, "longer than"),
        (
            {"$regex": "(" * 10 + "a" * 3 + ")" * 10 + "{1000}" * 3},
            senorita.ValidationError,
            "too complex",
        ),
    ],
)
def test_regex_errors(
    names: senorita.Collection, spec: Any, error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        names.find(mark({"n": spec}))


def test_unsupported_python_flags() -> None:
    with pytest.raises(senorita.ValidationError, match="unsupported re flags"):
        senorita.open_cluster()["a"]["b"].find({"n": re.compile("a", re.ASCII)})


def test_regex_cannot_freeze_a_query(names: senorita.Collection) -> None:
    # Catastrophic backtracking for a backtracking engine (exponential in n):
    # Python's re would take far longer than the age of the universe here.
    names.insert_one({"_id": 99, "n": "a" * 50_000 + "!"})
    start = time.process_time()
    assert ids(names.find(F.n.matches("^(a+)+$"))) == []
    assert time.process_time() - start < 2


def test_regex_type_is_usable_directly() -> None:
    pattern = _core.Regex("^h.llo", "i")
    assert pattern.is_match("HELLO world")
    assert not pattern.is_match("say hello")
    assert (pattern.pattern, pattern.flags) == ("^h.llo", "i")


def test_upsert_ignores_patterns(coll: senorita.Collection) -> None:
    coll.update_one({"n": re.compile("^z"), "k": 1}, {"$set": {"v": 2}}, upsert=True)
    doc = coll.find_one({"k": 1})
    assert doc is not None and "n" not in doc and doc["v"] == 2


# --- keyset pagination ------------------------------------------------------------


@pytest.fixture
def items(coll: senorita.Collection) -> senorita.Collection:
    coll.insert_many([{"_id": i, "g": i % 7, "s": f"s{i % 13:02}"} for i in range(200)])
    return coll


def paginate(coll: senorita.Collection, size: int, **find: Any) -> list[list[int]]:
    pages: list[list[int]] = []
    token = None
    while True:
        cursor = coll.find(limit=size, after=token, **find)
        page = [d["_id"] for d in cursor]
        if not page:
            return pages
        pages.append(page)
        token = cursor.last_token


def test_pages_in_id_order_cover_everything_once(items: senorita.Collection) -> None:
    pages = paginate(items, 30, filter={}, sort="_id")
    assert [i for page in pages for i in page] == list(range(200))
    assert len(pages) == 7


def test_id_order_pages_seek_instead_of_rescanning(items: senorita.Collection) -> None:
    first = items.find({}, sort="_id", limit=10)
    first.to_list()
    plan = items.find({}, limit=10, after=first.last_token).explain()  # no sort: _id order
    assert plan.records_examined == plan.returned == 10

    newest = items.find({}, sort=("_id", DESC), limit=5)
    assert [d["_id"] for d in newest] == [199, 198, 197, 196, 195]
    older = items.find({}, sort=("_id", DESC), limit=5, after=newest.last_token)
    assert older.explain().records_examined == 5  # a backward seek
    assert [d["_id"] for d in older] == [194, 193, 192, 191, 190]


@pytest.mark.parametrize("sort", [[("g", 1)], [("g", -1)], [("s", -1), ("g", 1)], [("_id", -1)]])
def test_pages_with_ties_match_one_big_query(items: senorita.Collection, sort: Any) -> None:
    whole = [d["_id"] for d in items.find(F.g != 3, sort=sort)]
    pages = paginate(items, 17, filter=F.g != 3, sort=sort)
    assert [i for page in pages for i in page] == whole


def test_pages_through_an_index_order(items: senorita.Collection) -> None:
    items.create_index([("g", 1), ("s", 1)])
    sort = [("g", 1), ("s", 1)]
    assert not items.find({}, sort=sort).explain().sort_in_memory
    whole = [d["_id"] for d in items.find({}, sort=sort)]
    assert [i for page in paginate(items, 23, filter={}, sort=sort) for i in page] == whole


def test_new_records_never_repeat_or_reappear(items: senorita.Collection) -> None:
    first = items.find({}, sort="_id", limit=50)
    seen = [d["_id"] for d in first]
    items.insert_many([{"_id": -1}, {"_id": 1000}])  # one before, one after the token
    rest = [d["_id"] for d in items.find({}, sort="_id", after=first.last_token)]
    assert -1 not in rest and 1000 in rest
    assert not set(seen) & set(rest)


def test_token_errors(items: senorita.Collection) -> None:
    cursor = items.find({}, sort="g", limit=5)
    cursor.to_list()
    token = cursor.last_token
    with pytest.raises(senorita.ValidationError, match="different sort"):
        items.find({}, sort="s", after=token).to_list()
    assert token is not None
    # Somebody who knows the format made this one: its signature is missing.
    unsigned = encode_record({"v": 1, "k": [], "p": b""})
    crafted = base64.urlsafe_b64encode(unsigned).rstrip(b"=").decode()
    for bad in ["", "not-a-token", "!!!", token[:-3], token + "+", "/" + token, crafted]:
        with pytest.raises(senorita.ValidationError, match="token"):
            items.find({}, sort="g", after=bad).to_list()
    with pytest.raises(senorita.ValidationError, match="str"):
        items.find({}, after=5).to_list()  # type: ignore[arg-type]


def test_last_token_needs_an_order(items: senorita.Collection) -> None:
    cursor = items.find({}, limit=3)
    cursor.to_list()
    with pytest.raises(senorita.InvalidOperation, match="sort"):
        _ = cursor.last_token
    empty = items.find({"g": 99}, sort="_id")
    assert empty.to_list() == [] and empty.last_token is None
