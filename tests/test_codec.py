from __future__ import annotations

import contextlib
import datetime as dt
import io
import struct
import subprocess
import sys
import threading
import time
import uuid
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from senorita import F, _core
from senorita._client.collection import _check_id
from senorita._client.records import Draft, Record, RecordList, RecordPart, read_draft, read_record
from senorita._codec import (
    FORMAT_VERSION,
    decode_record,
    encode_record,
    python_decode_record,
    python_encode_record,
)
from senorita._keys import encode_key, python_encode_key
from senorita._query import compile_filter
from senorita.errors import (
    CorruptionError,
    IncompatibleFormatError,
    ResourceLimitExceeded,
    SenoritaError,
    ValidationError,
)

field_names = st.text(min_size=1, max_size=12).filter(
    lambda s: not s.startswith("$") and "." not in s and "\x00" not in s
)
scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),  # includes big ints
    st.floats(allow_nan=False),
    st.text(),
    st.binary(),
    st.datetimes(timezones=st.just(dt.UTC)),
    st.dates(),
    st.decimals(allow_nan=False),
    st.uuids(),
)
values = st.recursive(
    scalars,
    lambda children: (
        st.lists(children, max_size=5) | st.dictionaries(field_names, children, max_size=5)
    ),
    max_leaves=25,
)
records = st.dictionaries(field_names, values, max_size=8)


@given(records)
def test_roundtrip(record: dict[str, Any]) -> None:
    assert decode_record(encode_record(record)) == record


@given(records)
def test_roundtrip_preserves_field_order(record: dict[str, Any]) -> None:
    assert list(decode_record(encode_record(record))) == list(record)


def test_types_come_back_exactly() -> None:
    record = {
        "big": 2**100,
        "neg_big": -(2**70),
        "dec": Decimal("12.50"),
        "raw": b"\x00\xff",
        "id": uuid.UUID(int=7),
        "day": dt.date(2026, 12, 10),
        "tuple": (1, 2),
    }
    decoded = decode_record(encode_record(record))
    assert decoded["big"] == 2**100
    assert decoded["dec"] == Decimal("12.50") and str(decoded["dec"]) == "12.50"
    assert decoded["raw"] == b"\x00\xff"
    assert decoded["id"] == uuid.UUID(int=7)
    assert decoded["tuple"] == [1, 2]  # tuples are stored as lists


def test_datetimes_are_stored_as_utc() -> None:
    plus5 = dt.timezone(dt.timedelta(hours=5))
    value = dt.datetime(2026, 12, 10, 15, 0, tzinfo=plus5)
    decoded = decode_record(encode_record({"t": value}))["t"]
    assert decoded == value
    assert decoded.tzinfo == dt.UTC
    assert decoded.hour == 10


def test_naive_datetime_rejected_by_default() -> None:
    with pytest.raises(ValidationError, match="naive datetime"):
        encode_record({"t": dt.datetime(2026, 1, 1)})


def test_naive_datetime_as_utc_when_configured() -> None:
    decoded = decode_record(encode_record({"t": dt.datetime(2026, 1, 1)}, naive="utc"))
    assert decoded["t"] == dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


@pytest.mark.parametrize("bad", [{1, 2}, object(), 1j])
def test_unsupported_types(bad: Any) -> None:
    with pytest.raises(ValidationError, match="unsupported type"):
        encode_record({"x": bad})


@pytest.mark.parametrize("name", ["", "$set", "a.b", "nul\x00", 5])
def test_bad_field_names(name: Any) -> None:
    with pytest.raises(ValidationError):
        encode_record({name: 1})
    with pytest.raises(ValidationError):
        encode_record({"ok": {name: 1}})


def test_surrogates_rejected() -> None:
    with pytest.raises(ValidationError):
        encode_record({"x": "\ud800"})


def test_size_limit() -> None:
    encode_record({"x": "a" * 100}, max_size=200)
    with pytest.raises(ResourceLimitExceeded):
        encode_record({"x": "a" * 300}, max_size=200)


def test_depth_limit() -> None:
    nested: dict[str, Any] = {"v": 1}
    for _ in range(10):
        nested = {"n": nested}
    encode_record(nested, max_depth=11)
    with pytest.raises(ResourceLimitExceeded):
        encode_record(nested, max_depth=10)


def test_top_level_must_be_mapping() -> None:
    with pytest.raises(ValidationError):
        encode_record([1, 2])  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "data",
    [b"", bytes([FORMAT_VERSION]), bytes([FORMAT_VERSION, 99]), bytes([FORMAT_VERSION, 9, 5, 0])],
)
def test_corrupt_input(data: bytes) -> None:
    with pytest.raises(CorruptionError):
        decode_record(data)


def test_unknown_version() -> None:
    with pytest.raises(IncompatibleFormatError):
        decode_record(bytes([FORMAT_VERSION + 1]) + encode_record({})[1:])


@given(st.binary(max_size=64))
def test_decoder_never_crashes_on_garbage(data: bytes) -> None:
    try:
        decode_record(data)
    except CorruptionError, IncompatibleFormatError:
        pass


@given(records, st.data())
def test_truncation_is_detected(record: dict[str, Any], data: st.DataObject) -> None:
    raw = encode_record(record)
    cut = data.draw(st.integers(1, len(raw) - 1)) if len(raw) > 1 else None
    if cut is not None:
        with pytest.raises(CorruptionError):
            decode_record(raw[:cut])


@given(
    when=st.datetimes(
        timezones=st.builds(
            dt.timezone, st.timedeltas(dt.timedelta(hours=-23), dt.timedelta(hours=23))
        )
    )
    | st.builds(
        lambda naive, hours: naive.replace(tzinfo=dt.timezone(dt.timedelta(hours=hours))),
        st.sampled_from([dt.datetime.min, dt.datetime.max]),
        st.integers(-23, 23),
    )
)
def test_every_datetime_that_is_stored_can_be_read_back(when: dt.datetime) -> None:
    """``9999-12-31T23:59-05:00`` is in the year 10000 in UTC. It used to be
    stored, and then every query that met the record failed."""
    try:
        raw = encode_record({"_id": 1, "t": when})
    except ValidationError:  # refused only if UTC really has no such datetime
        with pytest.raises(OverflowError):
            when.astimezone(dt.UTC)
    else:
        assert decode_record(raw) == {"_id": 1, "t": when}


def test_a_filter_may_compare_with_a_datetime_out_of_range() -> None:
    end = dt.datetime.max.replace(tzinfo=dt.timezone(dt.timedelta(hours=-5)))
    assert compile_filter(F.t <= end)({"t": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)})


# --- the Rust codec against the Python one (M6) ---------------------------------------------


def same(a: Any, b: Any) -> bool:
    """Equal, of the same types all the way down: True is not 1, and floats
    are compared by their bits, so -0.0 is not 0.0 and NaN is NaN."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return list(a) == list(b) and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(map(same, a, b, strict=True))
    if isinstance(a, float):
        return struct.pack("<d", a) == struct.pack("<d", b)
    if isinstance(a, dt.datetime):
        return a == b and a.tzinfo is b.tzinfo
    if isinstance(a, Decimal):
        return str(a) == str(b)
    return bool(a == b)


class Number(int):
    pass


class Text(str):
    pass


#: What the Rust decoder makes, or ``None`` for what it leaves to Python.
in_rust = _core.Decoder().quickly
#: Everything a record may hold, and much that it may not.
any_names = st.one_of(st.text(max_size=6), st.sampled_from(["", "$x", "a.b", "n\x00", "_id"]))
wide_scalars = st.one_of(
    scalars,
    st.floats(),  # NaN and infinities too
    st.integers(-(2**64), 2**64),
    st.sampled_from([2**63 - 1, -(2**63), 2**63, -(2**63) - 1, -0.0, "\ud800"]),
    st.datetimes(),  # naive
    st.datetimes(
        timezones=st.builds(
            dt.timezone,
            st.timedeltas(dt.timedelta(hours=-12), dt.timedelta(hours=12)).map(
                lambda d: dt.timedelta(minutes=d // dt.timedelta(minutes=1))
            ),
        )
    ),
    st.sampled_from(
        [
            dt.datetime.min.replace(tzinfo=dt.UTC),
            dt.datetime.max.replace(tzinfo=dt.UTC),
            dt.date.min,
            dt.date.max,
        ]
    ),
    st.builds(Number, st.integers()),
    st.builds(Text, st.text(max_size=5)),
    st.binary().map(bytearray),
    st.sampled_from([{1, 2}, 1j, object()]),
)
wide_values = st.recursive(
    wide_scalars,
    lambda children: (
        st.lists(children, max_size=4)
        | st.lists(children, max_size=4).map(tuple)
        | st.dictionaries(any_names, children, max_size=4)
        | st.dictionaries(st.integers(0, 3), children, max_size=2)
    ),
    max_leaves=20,
)


@settings(max_examples=500)
@given(
    st.dictionaries(any_names, wide_values, max_size=6),
    st.booleans(),
    st.integers(1, 6),
    st.integers(8, 3000),
)
def test_the_rust_encoder_writes_what_python_writes(
    doc: dict[str, Any], check_names: bool, depth: int, size: int
) -> None:
    try:
        want = python_encode_record(doc, max_size=size, max_depth=depth, check_names=check_names)
    except SenoritaError:
        want = None
    got = _core.encode_record(doc, size, depth, check_names)
    assert got is None or got == want, "never a record that Python refuses, nor other bytes"
    if want is None:
        with pytest.raises(SenoritaError):
            encode_record(doc, max_size=size, max_depth=depth, check_names=check_names)
    else:
        assert encode_record(doc, max_size=size, max_depth=depth, check_names=check_names) == want


@settings(max_examples=500)
@given(
    st.lists(
        st.dictionaries(st.sampled_from(["_id", "id", "a", "b", "$c"]), wide_values, max_size=4)
        | st.fixed_dictionaries({"a": wide_values, "_id": scalars, "id": scalars}),
        max_size=5,
    ),
    st.integers(0, 2),
    st.sampled_from(["_id", "id", "a"]),
    st.integers(1, 6),
    st.integers(8, 3000),
)
@example([{}], 0, "_id", 1, 22)  # with the new key, it is too large
def test_new_records_are_what_python_makes_of_them(
    docs: list[dict[str, Any]], start: int, name: str, depth: int, size: int
) -> None:
    ids, keys, raws = _core.new_records(docs, start, name, size, depth)
    assert len(ids) == len(keys) == len(raws)
    left = docs[start:]
    for doc, this, key, raw in zip(left, ids, keys, raws, strict=False):
        if name in doc:
            assert this is doc[name]
        else:
            assert type(this) is {"_id": uuid.UUID, "id": str}[name]
        _check_id(this, name)
        assert key == python_encode_key(this)
        # The field that identifies it is the first one.
        assert raw == python_encode_record({name: this} | doc, max_size=size, max_depth=depth)
    # The one after them is left to Python, because one of its parts is, or is an error.
    made = {"_id": uuid.UUID(int=1), "id": _core.new_id(), "a": None}[name]
    for doc in left[len(ids) : len(ids) + 1]:
        with contextlib.suppress(SenoritaError):
            this = doc.get(name, made)
            _check_id(this, name)
            parts = (
                _core.encode_key(this),
                _core.encode_record({name: this} | doc, size, depth, True),
            )
            assert None in parts


def test_new_records_come_in_parts() -> None:
    """Python goes on after each, so that other threads can run."""

    def sizes(docs: list[dict[str, Any]]) -> list[int]:
        found: list[int] = []
        while sum(found) < len(docs):
            ids, *_ = _core.new_records(docs, sum(found), "_id", 2**24, 100)
            assert ids == [doc["_id"] for doc in docs[sum(found) :][: len(ids)]]
            found.append(len(ids))
        return found

    assert sizes([{"_id": n} for n in range(2500)]) == [1024, 1024, 452]
    assert sizes([{"_id": n, "x": b"1" * 200_000} for n in range(7)]) == [3, 3, 1]
    assert _core.new_records([], 0, "_id", 2**24, 100) == ([], [], [])
    assert _core.new_records([{"_id": 1}], 1, "_id", 2**24, 100) == ([], [], [])


offsets = st.integers(-1439, 1439).map(lambda m: dt.timezone(dt.timedelta(minutes=m)))
usual_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(-(2**63), 2**63 - 1),
    st.integers(-(2**127) + 1, 2**127 - 1),
    st.floats(),
    st.text().filter(lambda s: not any("\ud800" <= c <= "\udfff" for c in s)),
    st.binary(),
    st.datetimes(timezones=st.just(dt.UTC)),
    st.datetimes(dt.datetime(2, 1, 1), dt.datetime(9998, 1, 1), timezones=offsets),
    st.dates(),
    st.decimals(),
    st.uuids(),
)
usual_records = st.dictionaries(
    field_names,
    st.recursive(
        usual_scalars,
        lambda children: (
            st.lists(children, max_size=5) | st.dictionaries(field_names, children, max_size=5)
        ),
        max_leaves=25,
    ),
    max_size=8,
)


@settings(max_examples=300)
@given(usual_records)
def test_usual_records_take_the_rust_path(doc: dict[str, Any]) -> None:
    data = _core.encode_record(doc, 2**24, 100, True)
    assert data is not None and data == python_encode_record(doc)
    got = in_rust(data)
    assert got is not None and same(got, python_decode_record(data))


def shape_of(value: Any, *, top: bool = True) -> Any:
    """The classes of the dicts and lists in ``value``."""
    if isinstance(value, dict):
        return type(value), {name: shape_of(item, top=False) for name, item in value.items()}
    return (type(value), [shape_of(item) for item in value]) if isinstance(value, list) else None


@settings(max_examples=300)
@given(usual_records)
def test_records_are_made_and_stored_in_rust(doc: dict[str, Any]) -> None:
    """A Record and a Draft hold what the dict does, in the classes that their own
    ``__init__`` gives, and are stored as the dict is."""
    data = python_encode_record(doc)
    plain = decode_record(data)
    for made, called in ((read_record(data), Record(plain)), (read_draft(data), Draft(plain))):
        assert repr(made) == repr(plain)  # NaN is not equal to itself
        assert shape_of(made) == shape_of(called)
        assert _core.encode_record(made, 2**24, 100, True) == data
    assert _core.Decoder(shape="record").quickly(data) is not None
    assert _core.Decoder(shape="draft").quickly(data) is not None
    again = _core.as_record(plain)
    assert type(again) is Record and shape_of(again) == shape_of(Record(plain))


def test_what_rust_leaves_to_python_becomes_a_record_too() -> None:
    deep: Any = {"k": [1]}
    for _ in range(300):
        deep = {"d": deep}
    data = python_encode_record({"_id": 1, "deep": deep}, max_depth=400)
    assert _core.Decoder(shape="record").quickly(data) is None
    record = read_record(data)
    assert type(record) is Record and record == decode_record(data)
    part = record
    for _ in range(301):
        part = next(iter(reversed(part.values())))
        assert type(part) is RecordPart
    assert type(part.k) is RecordList
    assert type(read_draft(data).deep.d.d) is Draft
    assert type(_core.as_record(decode_record(data)).deep.d.d) is RecordPart
    # Only the fields asked for, also in this case.
    assert _core.Decoder({"_id"}, True).decode(data) == {"_id": 1}
    assert _core.Decoder({"deep"}, False, "record").decode(data) == {"_id": 1}


def test_a_record_that_changes_while_it_is_stored() -> None:
    """On a free-threaded Python, another thread can change a dict or a list at any
    time. What is stored may be of any moment, but it must be a record."""
    items: list[int] = [1] * 50
    fields: dict[str, Any] = {f"n{i}": i for i in range(50)}
    doc = {"items": items, "fields": fields}
    record = {"a": 1, "_id": 1, "b": 2}
    done = threading.Event()

    def change() -> None:
        n = 0
        while not done.is_set():
            n += 1
            if n % 2:
                del items[10:]
                fields.pop("n7", None)
                fields.pop("n8", None)
                record.pop("_id", None)
            else:
                items.extend([2] * 40)
                fields.update(n7=n, n8=n)
                record["_id"] = 1

    thread = threading.Thread(target=change)
    thread.start()
    try:
        until = time.monotonic() + 0.5
        while time.monotonic() < until:
            for encode in (encode_record, python_encode_record):
                with contextlib.suppress(RuntimeError):  # "changed size during iteration"
                    assert set(python_decode_record(encode(doc))) == {"items", "fields"}
            for key_of in (encode_key, python_encode_key):
                with contextlib.suppress(RuntimeError):
                    assert key_of(doc)
            for new, _, raw in zip(*_core.new_records([record] * 5, 0, "_id", 999, 9), strict=True):
                assert python_decode_record(raw) == {"_id": new, "a": 1, "b": 2}
    finally:
        done.set()
        thread.join()


@settings(max_examples=300)
@given(records)
def test_the_rust_decoder_reads_what_python_reads(doc: dict[str, Any]) -> None:
    data = python_encode_record(doc)
    got = in_rust(data)
    assert got is not None, "every type is read in Rust"
    assert same(got, python_decode_record(data))


@settings(max_examples=500)
@given(records, st.data())
def test_damaged_records_are_never_read_differently(doc: dict[str, Any], data: Any) -> None:
    raw = bytearray(python_encode_record(doc))
    match data.draw(st.sampled_from(["flip", "cut", "add"])):
        case "flip":
            at = data.draw(st.integers(0, len(raw) - 1))
            raw[at] ^= data.draw(st.integers(1, 255))
        case "cut":
            del raw[data.draw(st.integers(0, len(raw) - 1)) :]
        case _:
            raw += data.draw(st.binary(min_size=1, max_size=4))
    damaged = bytes(raw)
    try:
        want: dict[str, Any] | None = python_decode_record(damaged)
    except SenoritaError:
        want = None
    got = in_rust(damaged)
    assert got is None or (want is not None and same(got, want))
    if want is None:
        with pytest.raises(SenoritaError):
            decode_record(damaged)


def test_the_limits_of_dates_and_numbers() -> None:
    doc = {
        "first": dt.datetime.min.replace(tzinfo=dt.UTC),
        "last": dt.datetime.max.replace(tzinfo=dt.UTC),
        "days": [dt.date.min, dt.date(1969, 12, 31), dt.date(2000, 2, 29), dt.date.max],
        "ints": [2**63 - 1, -(2**63), 0, -1],
        "floats": [-0.0, float("inf"), float("-inf"), float("nan"), 5e-324],
    }
    data = _core.encode_record(doc, 2**24, 100, True)
    assert data is not None and data == python_encode_record(doc)
    got = in_rust(data)
    assert got is not None and same(got, python_decode_record(data))


def test_the_time_zones_of_the_standard_library() -> None:
    # A zone file with +05:30, and +06:00 from 2026 on. (Windows has none by itself.)
    data = b"TZif" + bytes(16) + struct.pack(">6l", 0, 0, 0, 1, 2, 8)
    data += struct.pack(">l", 1767225600) + b"\x01"
    data += struct.pack(">lbB", 19800, 0, 0) + struct.pack(">lbB", 21600, 0, 4) + b"OLD\0NEW\0"
    zone = ZoneInfo.from_file(io.BytesIO(data), key="Test/Zone")
    summer, winter = dt.datetime(2025, 6, 1, 12, tzinfo=zone), dt.datetime(2026, 6, 1, tzinfo=zone)
    assert (summer.utcoffset(), winter.utcoffset()) == (
        dt.timedelta(hours=5, minutes=30),
        dt.timedelta(hours=6),
    )
    odd = dt.timezone(dt.timedelta(hours=-3, microseconds=7))
    for at in (summer, winter, dt.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=odd)):
        stored = _core.encode_record({"at": at}, 2**24, 100, True)
        assert stored is not None and stored == python_encode_record({"at": at})
        assert decode_record(stored) == {"at": at.astimezone(dt.UTC)}
        assert _core.encode_key(at) == python_encode_key(at)


class OwnZone(dt.tzinfo):
    def utcoffset(self, at: dt.datetime | None) -> dt.timedelta:
        return dt.timedelta(hours=1)


def test_other_time_zones_are_left_to_python() -> None:
    at = dt.datetime(2026, 1, 1, tzinfo=OwnZone())
    assert _core.encode_record({"at": at}, 2**24, 100, True) is None
    assert _core.encode_key(at) is None
    assert decode_record(encode_record({"at": at})) == {"at": at}


def test_years_that_utc_does_not_have() -> None:
    for at in (
        dt.datetime(1, 1, 1, tzinfo=dt.timezone(dt.timedelta(hours=1))),
        dt.datetime(9999, 12, 31, 23, tzinfo=dt.timezone(dt.timedelta(hours=-1))),
    ):
        assert _core.encode_record({"at": at}, 2**24, 100, True) is None
        with pytest.raises(ValidationError, match="out of range"):
            encode_record({"at": at})
        assert encode_key(at) == python_encode_key(at)


def test_more_names_than_the_decoder_keeps() -> None:
    """The names of fields are kept, but only so many (``objects.rs``)."""
    many = [{f"field_{n}_{i}": i for i in range(40)} for n in range(300)]
    odd = [{"": 1, "1st": 2, "é": 3, "x" * 23: 4, "y" * 24: 5, "né" * 12: 6}]
    wide = [{f"day{i}": i for i in range(1000)}]
    for _ in range(2):
        for doc in many + odd + wide:
            data = python_encode_record({"doc": doc}, check_names=False)
            assert list(decode_record(data)["doc"].items()) == list(doc.items())


def test_the_names_of_fields_are_kept() -> None:
    code = """
import sys
from senorita._codec import decode_record, encode_record
def names(doc):
    return [name for name in decode_record(encode_record(doc))]
once = [names({f"n{i}": 1})[0] for i in range(50_000)]  # these are data
price = "".join(["pri", "ce"])
names({price: 1, "b": 2})  # the second time it gets its place
[first], [second] = names({price: 3}), names({price: 4})
assert first is second is sys.intern(price)
"""
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)
