from __future__ import annotations

import datetime as dt
import struct
import uuid
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from senorita import F, _core
from senorita._codec import (
    FORMAT_VERSION,
    decode_record,
    encode_record,
    python_decode_record,
    python_encode_record,
)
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


usual_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(-(2**63), 2**63 - 1),
    st.floats(),
    st.text().filter(lambda s: not any("\ud800" <= c <= "\udfff" for c in s)),
    st.binary(),
    st.datetimes(timezones=st.just(dt.UTC)),
    st.dates(),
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
    got = _core.decode_record(data)
    assert got is not None and same(got, python_decode_record(data))


@settings(max_examples=300)
@given(records)
def test_the_rust_decoder_reads_what_python_reads(doc: dict[str, Any]) -> None:
    data = python_encode_record(doc)
    got = _core.decode_record(data)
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
    got = _core.decode_record(damaged)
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
    got = _core.decode_record(data)
    assert got is not None and same(got, python_decode_record(data))
