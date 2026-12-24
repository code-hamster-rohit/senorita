"""The matcher of stored records (M6 design, step 5). Whenever it answers, it
answers as the Python predicate does on the decoded record; it never answers
for a record that the decoder refuses; and queries return what they returned."""

from __future__ import annotations

import datetime as dt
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
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-3, max_value=3),
    st.integers(),  # beyond 64 bits too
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
OPERATORS = ["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists", "$not"]
UNKNOWN = ["$size", "$regex", "$type", "$all", "$contains", "$length", "$truthy"]


@st.composite
def filters(draw: st.DrawFn, depth: int = 0) -> dict[str, Any]:
    kind = draw(st.sampled_from(["value", "operator", "operator", "logical"][: 4 - (depth > 1)]))
    if kind == "logical":
        op = draw(st.sampled_from(["$and", "$or", "$nor"]))
        return {op: draw(st.lists(filters(depth + 1), min_size=1, max_size=3))}
    path = draw(paths)
    if kind == "value":
        return {path: draw(scalars | st.lists(scalars, max_size=2))}
    op = draw(st.sampled_from(OPERATORS + UNKNOWN))
    arg: Any
    if op in ("$in", "$nin", "$all"):
        arg = draw(st.lists(scalars, max_size=3))
    elif op in ("$exists", "$truthy"):
        arg = draw(st.booleans())
    elif op == "$size":
        arg = draw(st.integers(0, 3))
    elif op == "$length":
        arg = draw(st.integers(0, 3) | st.just(trusted({"$gt": 1})))
    elif op == "$regex":
        arg = "a"
    elif op == "$type":
        arg = "string"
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
        ({"name": trusted({"$regex": "^user"})}, None),  # the predicate decides
        ({"city": "Goa", "name": trusted({"$regex": "^x"})}, None),
        ({"city": "Pune", "name": trusted({"$regex": "^user"})}, False),  # no regex needed
        ({"price": Decimal("2.50")}, None),  # Decimal keys come from Python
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
