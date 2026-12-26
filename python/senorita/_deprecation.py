"""Marking parts of the API as deprecated (``docs/versioning.md``).

::

    @deprecated(since="1.2", removed_in="2.0", use="Collection.find()")
    def old_find(self, ...): ...

    def find(self, ..., old_name=_UNSET):
        if old_name is not _UNSET:
            warn_deprecated("the argument old_name of find()", since="1.2",
                            removed_in="2.0", use="new_name")

A deprecated name keeps working, unchanged, for at least two minor releases
and six months, and goes only in a major release. Each warning is a
:class:`~senorita.SenoritaDeprecationWarning` that says since when, until
when, and what to use instead.
"""

from __future__ import annotations

import functools
import warnings
from collections.abc import Callable
from typing import Any

from .errors import SenoritaDeprecationWarning

__all__ = ["deprecated", "warn_deprecated"]


def message(what: str, *, since: str, removed_in: str, use: str | None) -> str:
    instead = f"; use {use} instead" if use else ""
    return (
        f"{what} is deprecated since Senorita {since} and will be removed in "
        f"Senorita {removed_in}{instead}"
    )


def warn_deprecated(
    what: str, *, since: str, removed_in: str, use: str | None = None, stacklevel: int = 3
) -> None:
    """Warn that ``what`` is deprecated. ``stacklevel=3`` points at the code
    that called the function that calls this."""
    warnings.warn(
        message(what, since=since, removed_in=removed_in, use=use),
        SenoritaDeprecationWarning,
        stacklevel=stacklevel,
    )


def deprecated[F: Callable[..., Any]](
    *, since: str, removed_in: str, use: str | None = None
) -> Callable[[F], F]:
    """Mark a function or method as deprecated: each call warns, at the line
    that made it, and then runs it as before."""

    def mark(fn: F) -> F:
        what = f"{fn.__qualname__}()"

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            warn_deprecated(what, since=since, removed_in=removed_in, use=use)
            return fn(*args, **kwargs)

        doc = fn.__doc__ or ""
        notice = message(what, since=since, removed_in=removed_in, use=use)
        wrapper.__doc__ = f"{doc}\n\n.. deprecated:: {since}\n   {notice}.".lstrip()
        return wrapper  # type: ignore[return-value]

    return mark
