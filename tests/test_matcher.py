"""The matcher of stored records (M6 design, step 5). Whenever it answers, it
answers as the Python predicate does on the decoded record; it never answers
for a record that the decoder refuses; and queries return what they returned."""

from __future__ import annotations

import datetime as dt
import re
import struct
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import senorita
from senorita import F, _core, trusted
from senorita._codec import decode_record, encode_record
from senorita._query import compile_filter, compile_query
from senorita.errors import CorruptionError, SenoritaError

NAMES = ["a", "b", "c"]  # few names, so that filters meet the fields
#: Ints and floats that are nearly equal, where not every int is a float.
CLOSE = [2**53, 2**53 + 1, 2.0**53, 2**63 - 1, 2.0**63, -(2**63), -(2.0**63), 2**63, 2.0**53 + 2]
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-3, max_value=3),
    st.integers(),  # beyond 64 bits too
    st.sampled_from(CLOSE),
    st.sampled_from([0.0, -0.0, 0.5, 1.0, 2.5, float("inf"), float("-inf"), float("nan")]),
    st.floats(),
    st.sampled_from(["", "a", "b", "ab", "a\x00", "é"]),
    st.text(max_size=3),
    st.sampled_from([b"", b"a", b"\x00"]),
    st.datetimes(timezones=st.just(dt.UTC)),
    st.dates(),
    st.sampled_from([Decimal("1"), Decimal("1.0"), Decimal("-0"), Decimal("NaN")]),
    st.uuids(),
)
names = st.sampled_from(NAMES)
values = st.recursive(
    scalars,
    lambda children: st.lists(children, max_size=3) | st.dictionaries(names, children, max_size=3),
    max_leaves=8,
)
records = st.dictionaries(st.sampled_from([*NAMES, "d"]), values, max_size=4)
paths = st.sampled_from(["a", "b", "c", "d.a", "d.b", "a.a", "missing"])
#: All but $elemMatch: that one is left to the predicate.
OPERATORS = [
    *["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$not"],
    *["$size", "$regex", "$type", "$all", "$contains", "$length", "$truthy"],
]
TYPES = [
    *["null", "bool", "number", "int", "float", "decimal", "string", "bytes", "list", "dict"],
    *["datetime", "date", "uuid", "array", "object"],
]


@st.composite
def filters(draw: st.DrawFn, depth: int = 0) -> dict[str, Any]:
    kind = draw(st.sampled_from(["value", "operator", "operator", "logical"][: 4 - (depth > 1)]))
    if kind == "logical":
        op = draw(st.sampled_from(["$and", "$or", "$nor"]))
        return {op: draw(st.lists(filters(depth + 1), min_size=1, max_size=3))}
    path = draw(paths)
    if kind == "value":
        return {path: draw(scalars | st.lists(scalars, max_size=2))}
    op = draw(st.sampled_from(OPERATORS))
    arg: Any
    if op in ("$in", "$nin", "$all"):
        arg = draw(st.lists(scalars, max_size=3))
    elif op in ("$exists", "$truthy"):
        arg = draw(st.booleans())
    elif op == "$size":
        arg = draw(st.integers(0, 3))
    elif op == "$length":
        lengths = st.integers(0, 3) | st.sampled_from([1.0, Decimal("2.0"), 0.5, float("nan")])
        arg = draw(lengths)
        compare = draw(st.sampled_from([None, "$ne", "$gt", "$lte", "$in", "$nin"]))
        if compare is not None:
            arg = trusted({compare: [arg, 2] if compare in ("$in", "$nin") else arg})
    elif op == "$regex":
        arg = draw(st.sampled_from(["a", "^a", "b$", "^$", "é", "[^a]"]))
    elif op == "$type":
        arg = draw(st.sampled_from(TYPES) | st.lists(st.sampled_from(TYPES), max_size=3))
    elif op == "$not":
        arg = trusted({draw(st.sampled_from(["$gt", "$eq", "$in"])): draw(scalars)})
        if "$in" in arg.operators:
            arg = trusted({"$in": [arg.operators["$in"]]})
    else:
        arg = draw(scalars | st.lists(scalars, max_size=2))
    return {path: trusted({op: arg})}


def verdict(spec: dict[str, Any], raw: bytes) -> bool | None:
    return _core.Matcher(compile_query(spec)[1]).matches(raw)


@given(records, filters())
def test_the_matcher_answers_as_the_predicate(record: dict[str, Any], spec: Any) -> None:
    pred, program = compile_query(spec)
    raw = encode_record(record)
    answer = _core.Matcher(program).matches(raw)
    if answer is not None:
        assert answer == pred(decode_record(raw)), (spec, record)


@given(records, filters())
def test_the_matcher_knows_every_answer(record: dict[str, Any], spec: Any) -> None:
    """The predicate is asked only where a path leads through an array, or for integers
    of more than 128 bits."""

    def unusual(value: Any) -> bool:
        if isinstance(value, dict):
            return any(map(unusual, value.values()))
        if isinstance(value, (list, tuple)):
            return any(map(unusual, value))
        return isinstance(value, int) and not -(2**127) < value < 2**127

    if unusual(record) or any(isinstance(record.get(name), list) for name in ("a", "d")):
        return
    assert verdict(spec, encode_record(record)) is not None


@given(records, filters(), st.data())
def test_no_answer_for_a_record_the_decoder_refuses(
    record: dict[str, Any], spec: Any, data: st.DataObject
) -> None:
    raw = bytearray(encode_record(record))
    how = data.draw(st.sampled_from(["byte", "cut", "extend"]))
    if how == "byte":
        raw[data.draw(st.integers(0, len(raw) - 1))] = data.draw(st.integers(0, 255))
    elif how == "cut":
        del raw[data.draw(st.integers(0, len(raw) - 1)) :]
    else:
        raw += data.draw(st.binary(min_size=1, max_size=3))
    damaged = bytes(raw)
    answer = verdict(spec, damaged)
    try:
        doc = decode_record(damaged)
    except SenoritaError:
        assert answer is None
    else:
        if answer is not None:
            assert answer == compile_filter(spec)(doc)


@pytest.mark.parametrize("part", [b"where", b"abcdefgh", b"inside", b"xyz"])
def test_names_and_texts_that_are_not_utf8(part: bytes) -> None:
    """Of a field that the filter does not name, too, and however short they are."""
    record = {"n": 1, "where": "abcdefgh", "sub": {"inside": 2, "list": ["xyz"]}, "last": 3}
    raw = encode_record(record)
    assert raw.count(part) == 1 and verdict({"n": 1}, raw) is True
    for wrong in (b"\xff", b"\xc3", b"\x80"):
        damaged = raw.replace(part, part[:-1] + wrong)
        with pytest.raises(CorruptionError):
            decode_record(damaged)
        assert verdict({"n": 1}, damaged) is None
        assert _core.Decoder({"n"}, True).quickly(damaged) is None


@pytest.mark.parametrize(
    ("spec", "answer"),
    [
        ({"city": "Goa"}, True),
        ({"city": "Pune"}, False),
        ({"age": trusted({"$gt": 40, "$lt": 42})}, True),
        ({"age": trusted({"$gte": 41.5})}, False),
        ({"tags": "c"}, True),  # an element of the array
        ({"tags": ["a", "c"]}, True),  # the whole array
        ({"tags": trusted({"$in": ["x", "a"]})}, True),
        ({"tags": trusted({"$nin": ["x", "a"]})}, False),
        ({"sub.k": 1}, True),
        ({"sub.k": trusted({"$exists": False})}, False),
        ({"missing": None}, True),
        ({"missing": trusted({"$ne": None})}, False),
        ({"$or": [{"city": "Pune"}, {"age": 41}]}, True),
        ({"$nor": [{"city": "Pune"}, {"age": 41}]}, False),
        ({"age": trusted({"$not": trusted({"$gt": 50})})}, True),
        ((F.when < dt.datetime(2021, 1, 1, tzinfo=dt.UTC)).spec, True),
        ({"day": dt.date(2020, 2, 29)}, True),
        ({"score": trusted({"$gt": 12, "$lte": 12.5})}, True),
        ({"name": trusted({"$regex": "^user"})}, True),
        ({"name": trusted({"$regex": "^USER", "$options": "i"})}, True),
        ({"tags": re.compile("^c$")}, True),
        ({"city": "Goa", "name": trusted({"$regex": "^x"})}, False),
        ({"age": trusted({"$regex": "4"})}, False),
        ({"price": Decimal("2.50")}, True),
        ({"price": trusted({"$lt": 2.4999})}, False),
        ({"price": 2.5}, True),
        ({"big": 2**100}, True),
        ({"big": trusted({"$gt": 1e30})}, True),
        ({"near": trusted({"$gt": 2.0**53})}, True),  # not every int is a float
        ({"near": 2.0**53}, False),
        ({"near": trusted({"$lt": 2.0**53 + 2})}, True),
        ({"far": trusted({"$gt": 2**63 - 1})}, True),
        ({"far": trusted({"$lte": 2**63 - 1})}, False),
        ({"score": float("nan")}, False),
        ({"score": trusted({"$gt": float("nan")})}, True),  # it is below all numbers
        ({"age": trusted({"$lte": float("nan")})}, False),
        ({"no": float("nan")}, True),
        ({"no": trusted({"$lt": -float("inf")})}, True),
        ({"no": trusted({"$gte": 0})}, False),
        ({"tags": trusted({"$contains": "a"})}, True),
        ({"tags": trusted({"$contains": "b"})}, False),
        ({"name": trusted({"$contains": "0007"})}, True),
        ({"name": trusted({"$contains": ""})}, True),
        ({"name": trusted({"$contains": b"0007"})}, False),
        ({"raw": trusted({"$contains": b"\x00\x02"})}, True),
        ({"sub": trusted({"$contains": "k"})}, True),
        ({"sub": trusted({"$contains": 1})}, False),
        ({"age": trusted({"$contains": 41})}, False),
        ({"missing": trusted({"$contains": "a"})}, False),
        ({"tags": trusted({"$length": 2})}, True),
        ({"name": trusted({"$length": trusted({"$gt": 11, "$lt": 13})})}, True),
        ({"city": trusted({"$length": trusted({"$in": [1, 2]})})}, False),
        ({"word": trusted({"$length": 4})}, True),  # characters, not bytes
        ({"raw": trusted({"$length": 3})}, True),
        ({"age": trusted({"$length": trusted({"$ne": 1})})}, True),  # it has none
        ({"missing": trusted({"$length": 0})}, False),
        ({"tags": trusted({"$truthy": True})}, True),
        ({"nothing": trusted({"$truthy": True})}, False),
        ({"missing": trusted({"$truthy": False})}, True),
        ({"price": trusted({"$type": "decimal"})}, True),
        ({"tags": trusted({"$type": ["int", "string"]})}, True),
        ({"tags": trusted({"$size": 2})}, True),
        ({"name": trusted({"$size": 12})}, False),
        ({"tags": trusted({"$all": ["c", "a"]})}, True),
        ({"tags": trusted({"$all": []})}, False),
        ({"tags": trusted({"$elemMatch": trusted({"$gt": "b"})})}, None),  # the predicate decides
        ({"city": "Pune", "tags": trusted({"$elemMatch": trusted({"$gt": "b"})})}, False),
        ({"items.k": 1}, None),  # into an array of dicts: Python looks
    ],
)
def test_answers_on_a_usual_record(spec: dict[str, Any], answer: bool | None) -> None:
    record = {
        "_id": 7,
        "name": "user00000007",
        "age": 41,
        "city": "Goa",
        "score": 12.5,
        "tags": ["a", "c"],
        "sub": {"k": 1},
        "when": dt.datetime(2020, 1, 1, tzinfo=dt.UTC),
        "day": dt.date(2020, 2, 29),
        "price": Decimal("2.5"),
        "big": 2**100,
        "near": 2**53 + 1,
        "far": 2.0**63,
        "no": float("nan"),
        "raw": b"\x01\x00\x02",
        "word": "Café",
        "nothing": 0,
        "items": [{"k": 1}],
    }
    raw = encode_record(record)
    assert verdict(spec, raw) == answer
    if answer is not None:
        assert compile_filter(spec)(record) == answer


def test_a_name_given_twice_counts_as_the_decoder_keeps_it() -> None:
    def entry(name: bytes, value: int) -> bytes:
        return struct.pack("<I", len(name)) + name + b"\x03" + struct.pack("<q", value)

    raw = b"\x01\x09" + struct.pack("<I", 2) + entry(b"a", 1) + entry(b"a", 2)
    assert decode_record(raw) == {"a": 2}
    assert verdict({"a": 2}, raw) is True
    assert verdict({"a": 1}, raw) is False
    nested = b"\x01\x09" + struct.pack("<I", 1) + struct.pack("<I", 1) + b"d"
    nested += b"\x09" + struct.pack("<I", 2) + entry(b"a", 1) + entry(b"a", 2)
    assert decode_record(nested) == {"d": {"a": 2}}
    assert verdict({"d.a": 2}, nested) is True
    assert verdict({"d": {"a": 2}}, nested) is True  # its key too
    assert verdict({"d": trusted({"$length": 1})}, nested) is True


def test_a_false_number_of_entries_gets_no_answer() -> None:
    """A value is checked before its key is made, with room for as many
    entries as it says: there is no room for four billion, and an allocation
    that fails ends the process."""
    entry = struct.pack("<I", 1) + b"d" + b"\x09" + struct.pack("<I", 2**32 - 1)
    raw = b"\x01\x09" + struct.pack("<I", 1) + entry
    with pytest.raises(CorruptionError):
        decode_record(raw)
    assert verdict({"d": {"a": 2}}, raw) is None


@given(st.lists(records, max_size=30), st.lists(filters(), min_size=1, max_size=4))
def test_queries_return_what_the_predicate_says(docs: list[dict[str, Any]], specs: Any) -> None:
    with senorita.open_cluster() as cluster:
        coll = cluster["db"]["c"]
        if docs:
            coll.insert_many([{**doc, "_id": i} for i, doc in enumerate(docs)])
        stored = coll.find().to_list()
        for spec in specs:
            pred = compile_filter(spec)
            want = [d["_id"] for d in stored if pred(d)]
            assert [d["_id"] for d in coll.find(spec, sort="_id")] == want, spec
            assert coll.count(spec) == len(want)
            assert [d["_id"] for d in coll.find(spec, sort="_id").limit(2)] == want[:2]


def test_scans_and_counts_on_every_engine(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(
        {"_id": i, "k": i % 7, "s": f"s{i % 5}", "t": [i % 3, "x"], "d": {"v": i % 4}}
        for i in range(300)
    )
    coll.create_index("k")
    for spec in (
        {"s": "s1"},
        {"k": trusted({"$gte": 3}), "s": trusted({"$in": ["s1", "s2"]})},
        {"t": 2},
        {"d.v": trusted({"$ne": 1})},
        {"$or": [{"k": 0}, {"d.v": 3}]},
        {"s": trusted({"$regex": "1$"})},
    ):
        pred = compile_filter(spec)
        want = [i for i in range(300) if pred(coll.find_one({"_id": i}) or {})]
        assert [d["_id"] for d in coll.find(spec, sort="_id")] == want, spec
        assert coll.count(spec) == len(want)
        plan = coll.find(spec).limit(3).explain()
        assert plan.returned == min(3, len(want))
