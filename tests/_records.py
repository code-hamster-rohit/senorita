"""Records of all kinds, for what is done in Rust on stored bytes and in Python on
decoded records."""

from __future__ import annotations

import datetime as dt
import math
import uuid
from decimal import Decimal
from typing import Any

from hypothesis import strategies as st

HUGE = [2**130, -(2**127)]  # Python makes the keys of such numbers
SCALARS = st.sampled_from(
    [
        *(None, True, False, 0, 1, -1, 1.0, 0.5, -0.0, math.nan, math.inf, 2**63, 1 - 2**127),
        *(Decimal("1.0"), Decimal("-2.5"), Decimal("1E+5"), "", "a", "a\x00b", "é", "\U0001f600"),
        *(b"", b"a\xff", dt.date(2026, 12, 26), uuid.UUID(int=5)),
        dt.datetime(2026, 12, 26, 13, 5, tzinfo=dt.UTC),
        dt.datetime(2026, 12, 26, 13, 5, 0, 7, tzinfo=dt.timezone(dt.timedelta(hours=5.5))),
    ]
)
NAMES = st.sampled_from(["a", "b", "c", "0", "1"])
VALUES = st.recursive(
    SCALARS,
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(NAMES, inner, max_size=3),
    max_leaves=8,
)
RECORDS = st.dictionaries(NAMES, VALUES | VALUES | st.sampled_from(HUGE), max_size=4)
PATHS = st.lists(NAMES | st.sampled_from(["01", "1234567890"]), min_size=1, max_size=3)


def huge(value: Any) -> bool:
    """Whether a number in it is one of the ``HUGE`` ones."""
    if isinstance(value, dict):
        value = list(value.values())
    return any(map(huge, value)) if isinstance(value, list) else value in HUGE
