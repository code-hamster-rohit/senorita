"""Files that somebody else holds for a moment."""

from __future__ import annotations

import time
from collections.abc import Callable

__all__ = ["patiently"]


def patiently[T](attempt: Callable[[], T]) -> T:
    """What ``attempt`` returns, which opens, renames or deletes a file. While a
    virus scanner or another program has the file open, or another thread is just
    renaming it, Windows may deny that. So this tries for 0.6 s in all, waiting
    longer each time, as the engine does with its own files."""
    wait = 0.005
    while True:
        try:
            return attempt()
        except PermissionError:
            if wait >= 0.5:
                raise
        time.sleep(wait)
        wait *= 2
