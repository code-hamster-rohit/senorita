"""Deprecations (M7 design, step 4; docs/versioning.md)."""

from __future__ import annotations

import warnings

import pytest

import senorita
from senorita._deprecation import deprecated, warn_deprecated


def test_the_warning_is_a_deprecation_warning_of_senorita() -> None:
    assert issubclass(senorita.SenoritaDeprecationWarning, DeprecationWarning)
    assert "SenoritaDeprecationWarning" in senorita.__all__
    assert senorita.errors.SenoritaDeprecationWarning is senorita.SenoritaDeprecationWarning


class Thing:
    @deprecated(since="1.2", removed_in="2.0", use="Thing.new()")
    def old(self, x: int, *, y: int = 1) -> int:
        """Add."""
        return x + y


def test_a_deprecated_method_warns_at_the_caller_and_still_works() -> None:
    with pytest.warns(senorita.SenoritaDeprecationWarning) as caught:
        assert Thing().old(2, y=3) == 5
    (warning,) = caught
    assert str(warning.message) == (
        "Thing.old() is deprecated since Senorita 1.2 and will be removed in Senorita 2.0; "
        "use Thing.new() instead"
    )
    assert warning.filename == __file__, "it points at the line that called it"
    assert Thing.old.__name__ == "old"
    assert Thing.old.__doc__ is not None
    assert Thing.old.__doc__.startswith("Add.")
    assert ".. deprecated:: 1.2" in Thing.old.__doc__


def test_a_deprecated_argument_warns_at_the_caller() -> None:
    def call(**kwargs: object) -> None:
        if "old" in kwargs:
            warn_deprecated("the argument old of call()", since="1.1", removed_in="2.0")

    with pytest.warns(senorita.SenoritaDeprecationWarning, match=r"removed in Senorita 2\.0$"):
        call(old=1)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        call(new=1)  # nothing
