"""The public API, pinned (M7 design, step 4; docs/versioning.md).

The listing covers every name in ``senorita.__all__``, the public types that
they return, and the modules ``senorita.asyncio``, ``senorita.ejson``,
``senorita.errors`` and ``senorita.storage`` (provisional): classes and their bases, public methods
and properties with their signatures, the fields of dataclasses, the members
of enums, and the codes of the errors. It must equal ``tests/api.txt``.

To change the API on purpose, write the file again and add a changelog entry::

    python tests/test_api.py --write
"""

from __future__ import annotations

import builtins
import dataclasses
import difflib
import enum
import inspect
import re
import sys
from pathlib import Path
from typing import Any

import senorita
import senorita.asyncio
import senorita.storage
from senorita._client._planner import Explain
from senorita._client.aggregation import AggregationCursor
from senorita._client.aio import AsyncAggregationCursor, AsyncClusterEncryption, AsyncGroups
from senorita._client.encryption import ClusterEncryption
from senorita._client.selection import Groups
from senorita._core import FieldsAsAttributes
from senorita._query.builder import Field

PINNED = Path(__file__).with_name("api.txt")
#: Public, but not in ``__all__``: a star import must not hide Python's own.
NOT_BY_STAR = {"open"}
#: Public types that are not in ``senorita.__all__`` but come back from it.
RETURNED = {
    "AggregationCursor": AggregationCursor,
    "AsyncAggregationCursor": AsyncAggregationCursor,
    "AsyncClusterEncryption": AsyncClusterEncryption,
    "AsyncGroups": AsyncGroups,
    "ClusterEncryption": ClusterEncryption,
    "Explain": Explain,
    "Field": Field,
    "Groups": Groups,
}
#: Users get these from open(), indexing and methods: their constructors
#: take internal objects and are not part of the API.
HANDLES = {
    "AggregationCursor",
    "AsyncAggregationCursor",
    "AsyncCluster",
    "AsyncClusterEncryption",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncGroups",
    "AsyncSelection",
    "AsyncTransaction",
    "Cluster",
    "ClusterEncryption",
    "Collection",
    "Cursor",
    "Database",
    "Field",
    "Groups",
    "Record",
    "Selection",
    "Transaction",
}
_DUNDERS = (
    "__init__",
    "__bool__",
    "__call__",
    "__contains__",
    "__getattr__",
    "__getitem__",
    "__iter__",
    "__next__",
    "__aiter__",
    "__anext__",
    "__enter__",
    "__exit__",
    "__aenter__",
    "__aexit__",
    "__await__",
)


def _signature(obj: Any) -> str:
    try:
        text = str(inspect.signature(obj))
    except TypeError, ValueError:
        return "(...)"
    return re.sub(r" at 0x[0-9A-Fa-f]+", "", text)


def _ours(cls: type) -> bool:
    """A class of Senorita's, as opposed to Python's (Exception, Enum...)."""
    return cls.__module__.startswith("senorita")


def _bases(cls: type) -> list[type]:
    """The bases of the class, as users know them. The one that is written in Rust
    is a dict that finds its fields as attributes, too."""
    return [
        known
        for base in cls.__bases__
        for known in (base.__bases__ if base is FieldsAsAttributes else [base])
        if known is not object
    ]


class _Finding:
    """What ``FieldsAsAttributes`` adds to a dict."""

    def __getattr__(self, name: str) -> Any: ...


def _members(cls: type) -> dict[str, Any]:
    """Public members, with those inherited from Senorita's own bases."""
    found: dict[str, Any] = {}
    if issubclass(cls, FieldsAsAttributes):
        found["__getattr__"] = _Finding.__getattr__
    for base in reversed([c for c in cls.__mro__ if c is not object and _ours(c)]):
        found.update(vars(base))
    return found


def _class(name: str, cls: type) -> list[str]:
    bases = ", ".join(base.__qualname__ for base in _bases(cls))
    lines = [f"class {name}({bases})"]
    if issubclass(cls, senorita.SenoritaError):
        lines.append(f"    code = {cls.code!r}")
        lines.append(f"    retryable = {cls.retryable!r}")
    if issubclass(cls, enum.Enum):
        lines += [f"    member {member.name} = {member.value!r}" for member in cls]
        return lines
    fields = {f.name for f in dataclasses.fields(cls)} if dataclasses.is_dataclass(cls) else set()
    if dataclasses.is_dataclass(cls):
        lines += [f"    field {f.name}: {f.type}" for f in dataclasses.fields(cls)]
    for attr, value in sorted(_members(cls).items()):
        if attr in fields or (attr.startswith("_") and attr not in _DUNDERS):
            continue
        if attr == "__init__" and (name in HANDLES or dataclasses.is_dataclass(cls)):
            continue
        if attr in ("code", "retryable") and issubclass(cls, BaseException):
            continue
        if isinstance(value, property):
            lines.append(f"    property {attr}")
        elif isinstance(value, (classmethod, staticmethod)):
            kind = type(value).__name__
            lines.append(f"    {kind} {attr}{_signature(value.__func__)}")
        elif inspect.iscoroutinefunction(value):
            lines.append(f"    async def {attr}{_signature(value)}")
        elif inspect.isfunction(value):
            lines.append(f"    def {attr}{_signature(value)}")
        elif value is None:
            continue  # e.g. __iter__ = None: not iterable
        else:
            lines.append(f"    attribute {attr}: {type(value).__name__}")
    return lines


def _name(name: str, obj: Any) -> list[str]:
    if inspect.isclass(obj):
        return _class(name, obj)
    if inspect.isfunction(obj) or inspect.isbuiltin(obj):
        return [f"def {name}{_signature(obj)}"]
    if inspect.ismodule(obj):
        return [f"module {name}"]
    if name == "__version__" or not isinstance(obj, (int, str, float)):
        kinds = [cls.__name__ for cls in type(obj).__mro__]
        public = [kind for kind in kinds if kind in senorita.__all__]
        return [f"{name}: {(public or kinds)[0]}"]
    return [f"{name} = {obj!r}"]


def listing() -> str:
    lines = ["# senorita"]
    for name in sorted({*senorita.__all__, *NOT_BY_STAR}):
        lines += _name(name, getattr(senorita, name))
    lines.append("# returned by the above")
    for name, cls in sorted(RETURNED.items()):
        lines += _class(name, cls)
    for module in (senorita.asyncio, senorita.ejson, senorita.errors, senorita.storage):
        provisional = " (provisional)" if module is senorita.storage else ""
        lines.append(f"# {module.__name__}{provisional}")
        for name in sorted({*module.__all__, *(NOT_BY_STAR & vars(module).keys())}):
            lines += _name(name, getattr(module, name))
    return "\n".join(lines) + "\n"


def test_the_public_api_is_the_pinned_one() -> None:
    got, want = listing(), PINNED.read_text(encoding="utf-8")
    if got != want:
        diff = "".join(
            difflib.unified_diff(
                want.splitlines(keepends=True),
                got.splitlines(keepends=True),
                "tests/api.txt",
                "the API of this build",
            )
        )
        raise AssertionError(
            "the public API changed. If that is on purpose, run "
            f"`python tests/test_api.py --write` and add a changelog entry:\n{diff}"
        )


def test_a_star_import_hides_nothing_of_python() -> None:
    for module in (senorita, senorita.asyncio, senorita.ejson, senorita.errors, senorita.storage):
        assert not set(module.__all__) & {*vars(builtins), "asyncio"}


def test_every_returned_type_is_reachable() -> None:
    # They come back from public calls; none is in __all__ twice.
    assert not set(RETURNED) & set(senorita.__all__)
    assert set(HANDLES) <= set(senorita.__all__) | set(RETURNED)


if __name__ == "__main__":
    if sys.argv[1:] != ["--write"]:
        sys.exit("usage: python tests/test_api.py --write")
    PINNED.write_text(listing(), encoding="utf-8", newline="\n")
    print(f"wrote {PINNED}")
