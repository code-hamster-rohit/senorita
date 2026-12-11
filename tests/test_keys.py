from __future__ import annotations

import datetime as dt
import uuid
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from senorita.errors import ValidationError
from senorita.keys import encode_key, invert, tuple_key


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
