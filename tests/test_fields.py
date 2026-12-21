"""Records decoded with only the fields that a query needs (M6 design, step 8):
each part holds to what it stands for, so that a query answers as it does with
whole records, also for damaged ones."""

from __future__ import annotations

import datetime as dt
import re
import struct
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

import senorita
from senorita import _core, trusted
from senorita._client import _planner
from senorita._codec import decode_record, encode_record
from senorita._query import (
    compile_projection,
    compile_query,
    compiled_projection,
    projection_fields,
)
from senorita.errors import SenoritaError, ValidationError

NAMES = ["_id", "a", "b", "c", "d"]
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),  # beyond 64 bits too
    st.floats(),
    st.text(max_size=3),
    st.binary(max_size=3),
    st.datetimes(timezones=st.just(dt.UTC)),
    st.dates(),
    st.sampled_from([Decimal("1"), Decimal("1.0"), Decimal("-0"), Decimal("NaN"), Decimal("1E+3")]),
    st.uuids(),
)
values = st.recursive(
    scalars,
    lambda children: (
        st.lists(children, max_size=3)
        | st.dictionaries(st.sampled_from(NAMES), children, max_size=3)
    ),
    max_leaves=8,
)
records = st.dictionaries(st.sampled_from(NAMES), values, max_size=5)
some_names = st.frozensets(st.sampled_from([*NAMES, "missing"]))


def kept(doc: dict[str, Any], names: frozenset[str], keep: bool) -> dict[str, Any]:
    return {k: v for k, v in doc.items() if (k in names) == keep}


# --- the decoder --------------------------------------------------------------------------------


@given(records, some_names, st.booleans())
def test_the_fields_are_those_of_the_whole_record(
    record: dict[str, Any], names: frozenset[str], keep: bool
) -> None:
    raw = encode_record(record)
    part = _core.Fields(names, keep).decode(raw)
    assert part is not None  # a usual record is decoded in Rust
    # The same values of the same types, in the same order (NaN included).
    assert repr(part) == repr(kept(decode_record(raw), names, keep))


@given(records, some_names, st.booleans(), st.data())
def test_a_damaged_record_is_left_to_the_decoder(
    record: dict[str, Any], names: frozenset[str], keep: bool, data: st.DataObject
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
    part = _core.Fields(names, keep).decode(damaged)
    try:
        whole = decode_record(damaged)
    except SenoritaError:
        assert part is None  # so that the query decodes it whole, and raises the same
    else:
        if part is not None:
            assert repr(part) == repr(kept(whole, names, keep))


def test_a_name_given_twice_keeps_its_first_place_and_its_last_value() -> None:
    def entry(name: bytes, value: int) -> bytes:
        return struct.pack("<I", len(name)) + name + b"\x03" + struct.pack("<q", value)

    raw = b"\x01\x09" + struct.pack("<I", 3) + entry(b"a", 1) + entry(b"b", 2) + entry(b"a", 3)
    assert list(decode_record(raw).items()) == [("a", 3), ("b", 2)]
    assert list(_core.Fields({"a", "b"}, True).decode(raw).items()) == [("a", 3), ("b", 2)]
    assert _core.Fields({"a"}, True).decode(raw) == {"a": 3}
    assert _core.Fields({"b"}, False).decode(raw) == {"a": 3}
    assert _core.Fields({"a"}, False).decode(raw) == {"b": 2}


def test_what_is_not_a_record_is_left_to_the_decoder() -> None:
    fields = _core.Fields({"a"}, True)
    assert fields.decode(b"") is None
    assert fields.decode(b"\x02" + encode_record({"a": 1})[1:]) is None  # another version
    assert fields.decode(b"\x01\x03" + struct.pack("<q", 1)) is None  # not a dict
    assert fields.decode(bytearray(encode_record({"a": 1}))) is None  # not bytes
    deep: Any = 1
    for _ in range(300):
        deep = [deep]
    raw = b"\x01\x09" + struct.pack("<I", 2)
    raw += struct.pack("<I", 1) + b"a" + b"\x03" + struct.pack("<q", 1)
    nested = b"\x03" + struct.pack("<q", 1)
    for _ in range(300):
        nested = b"\x08" + struct.pack("<I", 1) + nested
    raw += struct.pack("<I", 1) + b"z" + nested
    assert fields.decode(raw) is None  # too deep, even where it is left out


# --- what a query reads -------------------------------------------------------------------------


paths = st.sampled_from(["a", "b", "d.a", "d.b", "a.a", "missing"])


@st.composite
def filters(draw: st.DrawFn, depth: int = 0) -> dict[str, Any]:
    kind = draw(st.sampled_from(["value", "operator", "operator", "logical"][: 4 - (depth > 1)]))
    if kind == "logical":
        op = draw(st.sampled_from(["$and", "$or", "$nor"]))
        return {op: draw(st.lists(filters(depth + 1), min_size=1, max_size=3))}
    path = draw(paths)
    if kind == "value":
        return {path: draw(scalars | st.lists(scalars, max_size=2))}
    op = draw(
        st.sampled_from(
            [
                *["$eq", "$ne", "$gt", "$lte", "$in", "$nin", "$exists", "$not", "$size"],
                *["$type", "$all", "$regex", "$elemMatch"],
            ]
        )
    )
    arg: Any
    if op in ("$in", "$nin", "$all"):
        arg = draw(st.lists(scalars, max_size=3))
    elif op == "$exists":
        arg = draw(st.booleans())
    elif op == "$size":
        arg = draw(st.integers(0, 3))
    elif op == "$regex":
        arg = "a"
    elif op == "$type":
        arg = "string"
    elif op == "$not":
        arg = trusted({"$gt": draw(scalars)})
    elif op == "$elemMatch":
        arg = draw(st.sampled_from([{"a": 1}, {"b": trusted({"$exists": True})}]))
    else:
        arg = draw(scalars)
    return {path: trusted({op: arg})}


@given(records, filters())
def test_a_filter_reads_only_the_fields_it_names(record: dict[str, Any], spec: Any) -> None:
    read: set[str] = set()
    try:
        pred, _ = compile_query(spec, fields=read)
    except ValidationError:
        assume(False)
    assert pred({k: v for k, v in record.items() if k in read}) == pred(record)


projections = st.one_of(
    st.dictionaries(st.sampled_from(["a", "b", "d.a", "d.b", "c"]), st.just(1), max_size=3),
    st.dictionaries(st.sampled_from(["a", "b", "d.a", "d.b", "c"]), st.just(0), max_size=3),
).flatmap(lambda spec: st.sampled_from([spec, {**spec, "_id": 0}, {**spec, "_id": 1}]))


@given(records, projections)
def test_a_projection_looks_only_at_its_fields(record: dict[str, Any], spec: Any) -> None:
    try:
        project = compile_projection(spec)
    except ValidationError:
        assume(False)
    fields = projection_fields(spec)
    if project is None:
        assert fields is None
        return
    assert fields is not None
    names, keep = fields
    assert repr(project(kept(record, names, keep))) == repr(project(record))


def test_projections_are_kept_by_their_spec() -> None:
    spec: dict[str, Any] = {"a": 1}
    first = compiled_projection(spec)
    assert compiled_projection({"a": 1}) is first
    assert compiled_projection({"a": True}) is first  # does the same
    spec["b"] = 1  # changed after use: another projection
    assert compiled_projection(spec)[1] == (frozenset({"_id", "a", "b"}), True)
    assert compiled_projection(["a"])[1] == (frozenset({"_id", "a"}), True)
    assert compiled_projection(None) == (None, None)
    for bad in ({"a": 2}, {"a": 1, "b": 0}, {"a": 1, "a.b": 1}, {"a": 1.0}):
        for _ in range(2):  # never kept: it raises every time
            with pytest.raises(ValidationError):
                compiled_projection(bad)


def test_what_a_query_decodes() -> None:
    def names(fields: _core.Fields | None) -> list[str] | None:
        doc = dict.fromkeys(["_id", "a", "b", "c", "d", "e", "at"], 1)
        return None if fields is None else list(fields.decode(encode_record(doc)) or {})

    projection = projection_fields({"a": 1})
    assert names(_planner.decoded_fields(None, {"a"}, None, ())) is None
    assert names(_planner.decoded_fields(projection, (), None, ())) == ["_id", "a"]
    order = [(("c", "x"), 1)]
    assert names(_planner.decoded_fields(projection, {"b"}, order, ())) == ["_id", "a", "b", "c"]
    without = projection_fields({"a": 0, "b": 0, "d.x": 0})
    assert names(_planner.decoded_fields(without, (), None, ())) == ["_id", "c", "d", "e", "at"]
    assert names(_planner.decoded_fields(without, {"a"}, None, ())) == [
        "_id",
        "a",
        "c",
        "d",
        "e",
        "at",
    ]
    # Nothing left out: the record is decoded whole, as without a projection.
    assert _planner.decoded_fields(without, {"a", "b"}, None, ()) is None


# --- queries ------------------------------------------------------------------------------------


@pytest.fixture
def spied(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Counts the records decoded in part, by any query."""
    calls: list[int] = []

    class Spy:
        def __init__(self, names: frozenset[str], keep: bool) -> None:
            self.inner = _core.Fields(names, keep)

        def decode(self, raw: bytes) -> dict[str, Any] | None:
            calls.append(1)
            return self.inner.decode(raw)

    monkeypatch.setattr(_planner, "_fields", Spy)
    return calls


def test_queries_answer_as_with_whole_records(cluster: senorita.Cluster, spied: list[int]) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many(
        {
            "_id": i,
            "k": i % 7,
            "s": f"s{i % 5}",
            "t": [i % 3, "x"],
            "d": {"v": i % 4},
            "big": "x" * 50,
        }
        for i in range(200)
    )
    coll.create_index("k")
    cases: list[tuple[Any, Any, Any]] = [
        ({"k": 3}, {"s": 1}, None),  # through the index
        ({"s": "s1"}, {"k": 1}, None),  # the matcher, on a field left out
        ({"s": re.compile("^s[12]$")}, {"k": 1, "_id": 0}, None),  # the predicate decides
        ({"t": 2}, {"d.v": 1}, [("s", -1), ("_id", 1)]),  # sorted by fields left out
        ({}, {"big": 0, "t": 0}, "k"),
        ({}, {"_id": 0}, None),
        ({}, {"_id": 1}, [("d.v", 1), ("_id", -1)]),
        ({"d.v": trusted({"$gte": 2})}, ["s"], None),
    ]
    for spec, projection, sort in cases:
        project = compile_projection(projection)
        assert project is not None
        whole = coll.find(spec, sort=sort).to_list()
        want = [project(doc) for doc in whole]
        spied.clear()
        assert coll.find(spec, projection, sort=sort).to_list() == want, (spec, projection)
        assert spied, "decoded in part"
        got = coll.find(spec, projection, sort=sort, limit=3).to_list()
        assert got == want[:3]
        assert coll.find_one(spec, projection, sort=sort) == (want[0] if want else None)
    assert coll.find_one({"_id": 4}, {"s": 1}) == {"_id": 4, "s": "s4"}


def test_pages_answer_as_with_whole_records(cluster: senorita.Cluster) -> None:
    coll = cluster["db"]["c"]
    coll.insert_many({"_id": i, "k": i % 7, "s": f"s{i % 5}"} for i in range(50))
    pages: list[list[Any]] = []
    token = None
    while True:
        cursor = coll.find({"k": trusted({"$lt": 5})}, {"_id": 0}, sort="s", limit=7)
        if token is not None:
            cursor = cursor.after(token)
        page = cursor.to_list()
        if not page:
            break
        pages.append(page)
        token = cursor.last_token
    whole = coll.find({"k": trusted({"$lt": 5})}, sort=[("s", 1), ("_id", 1)]).to_list()
    assert [doc for page in pages for doc in page] == [{"k": d["k"], "s": d["s"]} for d in whole]


def test_expired_records_stay_out_whatever_is_projected(
    cluster: senorita.Cluster, spied: list[int]
) -> None:
    coll = cluster["db"]["c"]
    coll.create_index("at", expire_after=60)
    now = dt.datetime.now(dt.UTC)
    old = now - dt.timedelta(days=1)
    coll.insert_many(
        {"_id": i, "k": i % 3, "at": old if i % 2 else now, "s": "x" * 20} for i in range(40)
    )
    want = sorted(i for i in range(40) if i % 2 == 0)
    assert [d["_id"] for d in coll.find({}, {"k": 1}, sort="_id")] == want
    assert [d["_id"] for d in coll.find({"k": 1}, {"at": 0, "s": 0}, sort="_id")] == [
        i for i in want if i % 3 == 1
    ]
    assert spied
    assert coll.find_one({"_id": 1}, {"k": 1}) is None  # expired
    assert coll.find_one({"_id": 2}, {"k": 1}) == {"_id": 2, "k": 2}
    assert coll.find_one({"k": 1}, {"s": 1}, sort="_id") == {"_id": 4, "s": "x" * 20}
