from __future__ import annotations

import datetime as dt
import decimal
import math
import uuid
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from senorita import _core
from senorita._client.records import Draft, Record
from senorita._keys import encode_key, invert, python_encode_key, tuple_key
from senorita.errors import SenoritaError, ValidationError


def sign(x: int) -> int:
    return (x > 0) - (x < 0)


def cmp(a: Any, b: Any) -> int:
    return (a > b) - (a < b)


numbers = st.one_of(
    st.integers(),
    st.floats(allow_nan=False),
    st.decimals(allow_nan=False),
)


@given(numbers, numbers)
def test_numbers_order_across_types(a: Any, b: Any) -> None:
    ka, kb = encode_key(a), encode_key(b)
    assert sign(cmp(ka, kb)) == cmp(a, b)


@given(st.text(), st.text())
def test_strings_order(a: str, b: str) -> None:
    assert sign(cmp(encode_key(a), encode_key(b))) == cmp(a, b)


@given(st.binary(), st.binary())
def test_bytes_order(a: bytes, b: bytes) -> None:
    assert sign(cmp(encode_key(a), encode_key(b))) == cmp(a, b)


@given(st.lists(st.integers(), max_size=4), st.lists(st.integers(), max_size=4))
def test_lists_order_like_python(a: list[int], b: list[int]) -> None:
    assert sign(cmp(encode_key(a), encode_key(b))) == cmp(a, b)


@given(st.datetimes(timezones=st.just(dt.UTC)), st.datetimes(timezones=st.just(dt.UTC)))
def test_datetimes_order(a: dt.datetime, b: dt.datetime) -> None:
    assert sign(cmp(encode_key(a), encode_key(b))) == cmp(a, b)


@given(st.tuples(st.text(), st.integers()), st.tuples(st.text(), st.integers()))
def test_tuple_keys_order_like_tuples(a: tuple[str, int], b: tuple[str, int]) -> None:
    assert sign(cmp(tuple_key(*a), tuple_key(*b))) == cmp(a, b)


@given(st.text(), st.text())
def test_invert_reverses_order(a: str, b: str) -> None:
    assert sign(cmp(invert(encode_key(a)), invert(encode_key(b)))) == -cmp(a, b)


@pytest.mark.parametrize(
    ("a", "b"),
    [
        (1, 1.0),
        (1, Decimal("1.000")),
        (0, -0.0),
        (Decimal("0E+5"), 0),
        (float("inf"), Decimal("Infinity")),
        ({"a": 1, "b": 2}, {"b": 2, "a": 1}),
    ],
)
def test_equal_values_encode_equal(a: Any, b: Any) -> None:
    assert encode_key(a) == encode_key(b)


def test_big_ints_beyond_float_precision() -> None:
    assert encode_key(2**53 + 1) > encode_key(2.0**53)
    assert encode_key(-(2**53) - 1) < encode_key(-(2.0**53))


def test_nan_sorts_below_all_numbers() -> None:
    assert encode_key(float("nan")) == encode_key(Decimal("NaN"))
    assert encode_key(float("nan")) < encode_key(float("-inf"))


def test_cross_type_order() -> None:
    ordered = [
        None,
        -5,
        3.5,
        "a",
        {"k": 1},
        [1],
        b"x",
        uuid.UUID(int=1),
        False,
        True,
        dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        dt.date(2026, 1, 1),
    ]
    keys = [encode_key(v) for v in ordered]
    assert keys == sorted(keys)


def test_bool_is_not_a_number() -> None:
    assert encode_key(True) != encode_key(1)


def test_naive_datetime_policy() -> None:
    with pytest.raises(ValidationError):
        encode_key(dt.datetime(2026, 1, 1))
    assert encode_key(dt.datetime(2026, 1, 1), "utc") == encode_key(
        dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    )


def test_unsupported_key_type() -> None:
    with pytest.raises(ValidationError):
        encode_key(object())


# --- the Rust keys against the Python ones (M6) ---------------------------------------------


class Number(int):
    pass


offsets = st.integers(-12 * 60, 12 * 60).map(lambda m: dt.timezone(dt.timedelta(minutes=m)))
key_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.integers(-(2**130), 2**130),
    st.floats(),  # NaN, infinities, -0.0 and subnormals too
    st.floats(width=32),
    st.decimals(),
    st.text(),
    st.sampled_from(["\ud800", "a\x00b", "\x00"]),
    st.binary(),
    st.binary().map(bytearray),
    st.uuids(),
    st.datetimes(),  # naive
    st.datetimes(timezones=st.just(dt.UTC)),
    st.datetimes(timezones=offsets),
    st.dates(),
    st.builds(Number, st.integers()),
    st.sampled_from([1j, object(), {1, 2}]),
)
key_values = st.recursive(
    key_scalars,
    lambda children: (
        st.lists(children, max_size=4)
        | st.lists(children, max_size=4).map(tuple)
        | st.dictionaries(st.text(max_size=4), children, max_size=4)
        | st.dictionaries(st.integers(0, 3), children, max_size=2)
    ),
    max_leaves=15,
)


@settings(max_examples=800)
@given(key_values)
def test_the_rust_keys_are_the_python_keys(value: Any) -> None:
    try:
        want: bytes | None = python_encode_key(value)
    except SenoritaError:
        want = None
    got = _core.encode_key(value)
    assert got is None or got == want, "never a key that Python refuses, nor another one"
    if want is None:
        with pytest.raises(SenoritaError):
            encode_key(value)
    else:
        assert encode_key(value) == want


usual_keys = st.recursive(
    st.one_of(
        st.none(),
        st.booleans(),
        st.integers(-(2**127), 2**127 - 1),
        st.floats(),
        st.text().filter(lambda s: not any("\ud800" <= c <= "\udfff" for c in s)),
        st.binary(),
        st.datetimes(timezones=st.just(dt.UTC)),
        st.datetimes(dt.datetime(2, 1, 1), dt.datetime(9998, 1, 1), timezones=offsets),
        st.dates(),
        st.decimals(),
        st.uuids(),
    ),
    lambda children: (
        st.lists(children, max_size=4)
        | st.lists(children, max_size=4).map(tuple)
        | st.dictionaries(
            st.text(max_size=4).filter(lambda s: not any("\ud800" <= c <= "\udfff" for c in s)),
            children,
            max_size=4,
        )
    ),
    max_leaves=15,
)


@settings(max_examples=500)
@given(usual_keys)
def test_usual_keys_take_the_rust_path(value: Any) -> None:
    got = _core.encode_key(value)
    assert got is not None and got == python_encode_key(value)


def test_the_limits_of_numbers() -> None:
    for value in [
        0,
        -0.0,
        2**63,
        -(2**63),
        2**127 - 1,
        -(2**127),
        5e-324,
        -5e-324,
        1.7976931348623157e308,
        2**63 + 1,
        -(2**64),
        10**19,
        10**38,
        2.0**53,
        2.0**52 - 0.5,
        1e37,
        1e38,
        1e39,
        1e-13,
        math.nextafter(1e-13, 0),
        0.1,
        -0.1,
        1e-7,
        123.456,
        float("nan"),
        float("inf"),
        float("-inf"),
        dt.datetime.min.replace(tzinfo=dt.UTC),
        dt.datetime.max.replace(tzinfo=dt.UTC),
        dt.date.min,
        dt.date.max,
        *map(
            Decimal,
            [
                *["0", "-0", "0.000", "0E+9", "1", "-1.50", "1200", "0.00012", "1E+3", "1.23E-7"],
                *["NaN", "-NaN", "sNaN", "NaN123", "Infinity", "-Infinity"],
                *["9E+999999999999999999", "-1E-1999999999999999997"],
                "1234567890" * 20,
            ],
        ),
    ]:
        got = _core.encode_key(value)
        assert got is not None and got == python_encode_key(value), value


def test_the_context_of_decimals_does_not_matter() -> None:
    with decimal.localcontext() as context:
        context.capitals = 0
        context.prec = 3
        value = Decimal("1.23456E+20")
        assert str(value) == "1.23456e+20"
        assert _core.encode_key(value) == python_encode_key(value) == encode_key(123456 * 10**15)


@given(usual_keys)
def test_records_have_the_keys_of_their_dicts(value: Any) -> None:
    key = python_encode_key({"v": value})
    assert _core.encode_key(Record({"v": value})) == key
    assert _core.encode_key(Draft({"v": value})) == key


@settings(max_examples=300)
@given(st.lists(key_values, max_size=4))
def test_tuple_keys_are_the_python_ones(parts: list[Any]) -> None:
    try:
        want: bytes | None = b"".join(python_encode_key(part, "utc") for part in parts)
    except SenoritaError:
        want = None
    if want is None:
        with pytest.raises(SenoritaError):
            tuple_key(*parts)
    else:
        assert tuple_key(*parts) == want
