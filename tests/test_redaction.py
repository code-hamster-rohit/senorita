"""Error messages never show stored or queried values (plan 8.12; M4 design 5.2).

Applications log exceptions, so a value in a message ends up in a log file.
Names may be shown: databases, collections, indexes, fields, operators, types.
"""

from __future__ import annotations

import ast
import datetime as dt
import re
import traceback
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

import senorita
from senorita import F, ejson, literal, trusted
from senorita._codec import encode_record
from senorita._keys import encode_key
from senorita._query import compile_filter, compile_update
from senorita._query.expr import compile_expr

MARKER = "planted" + "-value"  # in two parts, so no line of this file shows it in a traceback
BAD_PATTERN = f"({MARKER}"
HUGE = Decimal("9.9E+999999")


def logged(call: Callable[[], Any]) -> tuple[Exception, str]:
    """The error ``call`` raises, and everything a log would show of it."""
    with pytest.raises(Exception) as caught:  # noqa: PT011 (any error must be clean)
        call()
    error = caught.value
    notes = " ".join(getattr(error, "__notes__", []))
    return error, f"{''.join(traceback.format_exception(error))} {error!r} {error.args} {notes}"


def check(call: Callable[[], Any]) -> None:
    error, text = logged(call)
    assert isinstance(error, senorita.SenoritaError), f"{type(error).__name__}: not one of ours"
    assert MARKER not in text, str(error)


#: Values in every position of a filter, an update, an expression and a record
#: where they can be wrong.
FILTERS: list[Any] = [
    MARKER,
    [MARKER],
    {"a": {"$gt": MARKER}},
    {"a": {"$gt": MARKER, "b": MARKER}},
    {"a": trusted({"$bogus": MARKER})},
    {"a": trusted({"$in": MARKER})},
    {"a": trusted({"$all": MARKER})},
    {"a": trusted({"$size": MARKER})},
    {"a": trusted({"$exists": MARKER})},
    {"a": trusted({"$type": MARKER})},
    {"a": trusted({"$type": [MARKER]})},
    {"a": trusted({"$not": MARKER})},
    {"a": trusted({"$elemMatch": MARKER})},
    {"a": trusted({"$regex": BAD_PATTERN})},
    {"a": trusted({"$regex": [MARKER]})},
    {"a": trusted({"$regex": "a", "$options": MARKER})},
    {"a": trusted({"$regex": "a", "$options": [MARKER]})},
    {"a": re.compile(MARKER, re.ASCII)},
    {"a": re.compile(MARKER.encode())},
    {"a": {"k": MARKER, "s": {1, 2}}},
    {"a": {"k": MARKER, 5: 1}},
    {"a": [MARKER, "\ud800"]},
    {"a": {MARKER[:0] + "k\ud800": MARKER}},
    {"$or": MARKER},
    {"$where": MARKER},
    {"$bogus": MARKER},
    {(MARKER,): 1},
    literal(MARKER),
    trusted({"$gt": MARKER}),
]
UPDATES: list[Any] = [
    MARKER,
    {"$set": MARKER},
    {"$bogus": {"a": MARKER}},
    {"a": MARKER},
    {"$inc": {"a": MARKER}},
    {"$mul": {"a": [MARKER]}},
    {"$pop": {"a": MARKER}},
    {"$currentDate": {"a": MARKER}},
    {"$push": {"a": {"$each": [MARKER]}}},
    {"$push": {"a": trusted({"$each": MARKER})}},
    {"$push": {"a": trusted({"$each": [MARKER], "$slice": MARKER})}},
    {"$pull": {"a": {"$gt": MARKER}}},
    {"$set": {"a": trusted({"$each": [MARKER]})}},
    {"$rename": {"a": [MARKER]}},
    {"$min": {"a": {MARKER, 1}}},
]
EXPRESSIONS: list[Any] = [
    {"$bogus": MARKER},
    {"$add": [1, 2], "b": MARKER},
    {"$add": ["$m", 1]},
    {"$subtract": ["$m", 1]},
    {"$subtract": [MARKER]},
    {"$abs": "$m"},
    {"$concat": ["$m", 5]},
    {"$size": "$m"},
    {"$in": [1, "$m"]},
    {"$arrayElemAt": ["$m", 0]},
    {"$cond": {"if": MARKER}},
    {"$divide": ["$m", 0]},
    {"$divide": [10**400, "$one"]},
    {"$multiply": [HUGE, HUGE]},
    {"$mod": [HUGE, 7]},
    trusted({"$gt": MARKER}),
]
RECORDS: list[Any] = [
    MARKER,
    {"_id": [MARKER]},
    {"a": {1, MARKER}},
    {"a": {5: MARKER}},
    {"$a": MARKER},
    {"a.b": MARKER},
    {"m": MARKER, "a": "\ud800"},
    {"m": MARKER, "a\ud800": MARKER},
    {"m": MARKER, "t": dt.datetime(2026, 1, 1)},
    {"m": MARKER, "t": dt.datetime.max.replace(tzinfo=dt.timezone(dt.timedelta(hours=-9)))},
    {"a": literal(MARKER)},
    {"a": F.b},
]


@pytest.mark.parametrize("number", range(len(FILTERS)))
def test_filters(number: int) -> None:
    check(lambda: compile_filter(FILTERS[number]))


@pytest.mark.parametrize("number", range(len(UPDATES)))
def test_updates(number: int) -> None:
    check(lambda: compile_update(UPDATES[number])({"a": MARKER}, False))


@pytest.mark.parametrize("number", range(len(EXPRESSIONS)))
def test_expressions(number: int) -> None:
    check(lambda: compile_expr(EXPRESSIONS[number])({"m": MARKER, "one": 1}))


@pytest.mark.parametrize("number", range(len(RECORDS)))
def test_records(number: int) -> None:
    with senorita.open_cluster() as cluster:
        check(lambda: cluster["db"]["c"].insert_one(RECORDS[number]))


def test_updates_that_do_not_fit_the_record() -> None:
    for update in (
        {"$inc": {"m": 1}},
        {"$push": {"m": 1}},
        {"$pull": {"m": 1}},
        {"$pop": {"m": 1}},
        {"$set": {"m.x": MARKER}},
        {"$set": {"l.5000": MARKER}},
        {"$mul": {"big": HUGE}},
    ):
        check(
            lambda update=update: compile_update(update)({"m": MARKER, "l": [], "big": HUGE}, False)
        )


def test_collections(coll: senorita.Collection, tmp_path: Path) -> None:
    coll.insert_one({"_id": MARKER, "email": MARKER, "tags": [MARKER], "more": [MARKER]})
    coll.create_index("email", unique=True)
    path = tmp_path / "in.ndjson"
    path.write_text('{"a": 1}\n{"a": {"$date": "' + MARKER + '"}}\n', encoding="utf-8")
    calls: list[Callable[[], Any]] = [
        lambda: coll.insert_one({"_id": MARKER}),
        lambda: coll.insert_many([{"_id": MARKER + "2"}, {"_id": MARKER + "2"}]),
        lambda: coll.insert_one({"email": MARKER}),
        lambda: coll.insert_many([{"email": MARKER + "3"}, {"email": MARKER + "3"}]),
        lambda: coll.create_index(["tags", "more"]),
        lambda: coll.update_one({"_id": MARKER}, {"$set": {"_id": MARKER}}),
        lambda: coll.replace_one({"_id": MARKER}, {"_id": MARKER + "4"}),
        lambda: coll.find({}, sort=[("a", MARKER)]),
        lambda: coll.find({}, sort=[(MARKER, MARKER, MARKER)]),
        lambda: coll.find({}, sort=5),
        lambda: coll.find({}, {"a": MARKER}),
        lambda: coll.find({}, skip=MARKER),  # type: ignore[arg-type]
        lambda: coll.find({}, limit=MARKER),  # type: ignore[arg-type]
        lambda: coll.find({}, timeout=MARKER),
        lambda: coll.find({}, after=MARKER).to_list(),
        lambda: coll.aggregate([{"$match": {"a": MARKER}, "$limit": MARKER}]),
        lambda: coll.aggregate([{"$limit": MARKER}]),
        lambda: coll.aggregate([{"$sort": MARKER}]),
        lambda: coll.aggregate([{"$group": {"_id": 1, "n": MARKER}}]),
        lambda: (
            coll.aggregate([{"$group": {"_id": 1, "n": {"$sum": HUGE}}}] * 1).to_list()
            and coll.aggregate([{"$addFields": {"x": {"$abs": "$email"}}}]).to_list()
        ),
        lambda: coll.import_ndjson(path),
        lambda: coll.import_ndjson(path, batch_size=MARKER),  # type: ignore[arg-type]
    ]
    for call in calls:
        check(call)
    error, _ = logged(lambda: coll.insert_one({"_id": MARKER}))
    assert isinstance(error, senorita.DuplicateKeyError) and error.key == MARKER  # for the program
    error, _ = logged(lambda: coll.insert_one({"email": MARKER}))
    assert isinstance(error, senorita.DuplicateKeyError) and error.key == {"email": MARKER}


def test_the_short_words() -> None:
    products = senorita.open_cluster()["main"].products
    products.database.create_collection("products", key="name")
    lamp = products.add(name=MARKER, text=MARKER, tags=[MARKER], size={"a": MARKER})
    every = products.all()
    calls: list[Callable[[], Any]] = [
        lambda: products.add(MARKER),
        lambda: products.add([MARKER]),
        lambda: products.add({"text": MARKER}),
        lambda: products.add([{"name": 1}], text=MARKER),
        lambda: products.add(name=[MARKER]),
        lambda: products.get({MARKER: MARKER}),
        lambda: products.get(MARKER, text=MARKER),
        lambda: products.get(text={1, MARKER}),
        lambda: products.where(MARKER),
        lambda: products.where({"name": MARKER}),
        lambda: products.where(text=trusted({"$gt": MARKER})),
        lambda: products.where(t"text > {MARKER} and len({MARKER}) == 1"),
        lambda: products.sort([MARKER]),
        lambda: products.limit(MARKER),  # type: ignore[arg-type]
        lambda: products.skip(MARKER),  # type: ignore[arg-type]
        lambda: products.show(MARKER),  # type: ignore[arg-type]
        lambda: products.only([MARKER]),  # type: ignore[arg-type]
        lambda: products.sum("text"),
        lambda: products.average("tags"),
        lambda: products.group("text").sum("tags"),
        lambda: products.group("size").count(),
        lambda: products.update(text=MARKER),
        lambda: products.delete(MARKER),
        lambda: every.update(MARKER),  # type: ignore[arg-type]
        lambda: every.update({"text": MARKER}),  # type: ignore[arg-type]
        lambda: every.update(name=MARKER[1:]),
        lambda: every.update(t"text -= {MARKER}"),
        lambda: every.update(t"text += 1"),
        lambda: every.update(t"size.append({MARKER})"),
    ]
    for call in calls:
        check(call)
    changes: list[Callable[[], Any]] = [
        lambda: setattr(lamp, "text", MARKER),
        lambda: lamp.update(text=MARKER),
        lambda: lamp.tags.append(MARKER),
        lambda: lamp.size.pop(MARKER),
        lambda: lamp.other,
        lambda: MARKER in products,
    ]
    for call in changes:
        assert MARKER not in logged(call)[1]
    assert MARKER not in repr(products.where(name=MARKER))


@pytest.mark.parametrize(
    "kind", ["date", "dateOnly", "decimal", "binary", "uuid", "bigint", "float"]
)
def test_extended_json(kind: str) -> None:
    check(lambda: ejson.loads(f'{{"a": {{"${kind}": "{MARKER}!"}}}}'))
    check(lambda: ejson.loads(f'{{"a": {{"${kind}": ["{MARKER}"]}}}}'))
    check(lambda: ejson.loads(f'{{"a": "{MARKER}'))


def test_reprs_hide_values() -> None:
    from senorita._core import Regex

    for value in (
        literal(MARKER),
        trusted({"$gt": MARKER}),
        F.a == MARKER,
        F.a.in_([MARKER]),
        Regex(MARKER),
        senorita.Encryption("passphrase", passphrase=MARKER),
        senorita.Encryption("env", recovery_key=MARKER),
    ):
        assert MARKER not in repr(value)


def test_names_are_escaped_and_cut_short() -> None:
    for call in (
        lambda: compile_filter({"$" + "x" * 5_000: 1}),
        lambda: compile_filter({"a": {"$ne\n[fake log line]": 1}}),
        lambda: encode_record({"$" + "y" * 5_000 + "\n": 1}),
        lambda: F["$" + "z" * 5_000],
        lambda: senorita.open_cluster()["db"]["\n" * 500],
    ):
        error, _ = logged(call)
        assert isinstance(error, senorita.ValidationError)
        assert len(str(error)) < 500 and "\n" not in str(error)


def test_a_regex_error_still_says_what_is_wrong() -> None:
    for pattern, reason in {
        "(a": "unclosed group",
        "a{5,2}": "repetition",
        r"\q": "escape sequence",
        "[z-a]": "range",
        r"(a)\1": "backreferences",
    }.items():
        with pytest.raises(senorita.ValidationError, match=reason):
            compile_filter(F.a.matches(pattern))


def test_no_message_is_built_from_a_raw_value() -> None:
    """Reads the library's own source: ``{value!r}`` in an error is how a value
    leaks. Names go through ``shown()``, and values show their type."""
    package = Path(senorita.__file__).parent
    found = []
    for path in sorted(package.rglob("*.py")):
        if path.name == "_config.py":
            continue  # settings, not data
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Call) and "Error" in ast.unparse(node.func):
                for part in ast.walk(node):
                    if isinstance(part, ast.FormattedValue) and part.conversion == ord("r"):
                        text = ast.unparse(part.value)
                        if text != "self" and not (path.name == "filter.py" and text == "filter"):
                            found.append(f"{path.name}:{node.lineno}: {text}")
    assert found == []


def test_keys_show_only_types() -> None:
    check(lambda: encode_key({"a": MARKER, "b": {1, 2}}))
    check(lambda: encode_key({5: MARKER}))
