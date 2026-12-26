"""Numbers, and sums and averages of them: for updates, pipelines, ``sum()`` and
``average()``."""

from __future__ import annotations

from decimal import ROUND_FLOOR, Clamped, Decimal, Inexact, Rounded, Subnormal, getcontext
from math import isfinite
from typing import Any

__all__ = ["Total", "as_decimal", "exact_digits", "in_one_kind", "is_number"]


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def as_decimal(value: float | Decimal) -> Decimal:
    """A float as Python shows it: 0.9 is ``Decimal("0.9")``, so that nine tenths
    of ``Decimal("35")`` are 31.5, not 31.50000000000000077715611724."""
    return Decimal(float.__repr__(value) if isinstance(value, float) else value)


def in_one_kind(a: Any, b: Any) -> tuple[Any, Any]:
    """Two numbers to compute with. Python does not mix decimals with floats: if one
    is a decimal, both are."""
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return as_decimal(a), as_decimal(b)
    return a, b


def exact_digits() -> int:
    """For ``senorita._core.Grouper``: a decimal with fewer digits than this many, or as
    many, comes out of the current context as it is. 0: this context does more than
    round the others."""
    context = getcontext()
    unusual = (
        context.rounding == ROUND_FLOOR  # then 1 - 1 is -0
        or context.clamp
        or context.Emin > -2000
        or context.Emax < 2000
        or any(context.traps[signal] for signal in (Clamped, Inexact, Rounded, Subnormal))
    )
    return 0 if unusual else context.prec


def _plus(total: float, lost: float, value: float) -> tuple[float, float]:
    """``total + value``, and ``lost`` with what this addition loses."""
    after = total + value
    if abs(total) >= abs(value):
        return after, lost + ((total - after) + value)
    return after, lost + ((value - after) + total)


class Total:
    """Adds up numbers, and counts them.

    Integers are added exactly. For floats, what each addition loses is kept
    apart and added at the end (Neumaier's sum), as Python's own ``sum()`` does:
    ten times 0.1 is 1.0. With a ``Decimal`` among the numbers the sum is one,
    and a float counts as Python shows it.

    Raises ``ArithmeticError`` for a sum that is out of range.
    """

    __slots__ = ("_decimal", "_float", "_int", "_lost", "count")

    def __init__(self) -> None:
        self.count = 0
        self._int = 0
        self._float: float | None = None
        self._lost = 0.0
        self._decimal: Decimal | None = None

    def add(self, value: float | Decimal) -> None:
        """``value``: a number (``is_number``)."""
        self.count += 1
        if isinstance(value, float):
            if self._float is None:
                self._float = value
            else:
                self._float, self._lost = _plus(self._float, self._lost, value)
        elif isinstance(value, Decimal):
            self._decimal = value if self._decimal is None else self._decimal + value
        else:
            self._int += value

    def sum(self) -> Any:
        """0 if there were no numbers."""
        total: Any = self._int
        if self._float is not None:
            total, lost = _plus(self._float, self._lost, float(self._int))
            # Past the largest float, what was lost is no number any more.
            total += lost if isfinite(lost) else 0.0
        return total if self._decimal is None else self._decimal + as_decimal(total)

    def average(self) -> Any:
        """``None`` if there were no numbers."""
        return self.sum() / self.count if self.count else None
