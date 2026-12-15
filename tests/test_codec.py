from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from senorita import F
from senorita.codec import FORMAT_VERSION, decode_record, encode_record
from senorita.errors import (
    CorruptionError,
    IncompatibleFormatError,
    ResourceLimitExceeded,
    ValidationError,
)
from senorita.query import compile_filter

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
