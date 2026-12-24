"""Sums and averages, for pipelines and for ``sum()`` and ``average()``."""

from __future__ import annotations

from decimal import Decimal
from math import isfinite
from typing import Any

from .update import _decimal

__all__ = ["Total", "is_number"]


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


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
        return total if self._decimal is None else self._decimal + _decimal(total)

    def average(self) -> Any:
        """``None`` if there were no numbers."""
        return self.sum() / self.count if self.count else None
