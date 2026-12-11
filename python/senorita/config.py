"""Configuration (readme section 14).

Precedence, highest first: arguments in code, environment variables
(``SENORITA_<SECTION>__<KEY>``), ``senorita.toml``, defaults.
"""

from __future__ import annotations

import os
import re
import tomllib
import warnings
from collections.abc import Callable, Mapping
from dataclasses import dataclass, fields, replace
from pathlib import Path
from typing import Any, Literal

from .errors import ConfigurationError

__all__ = ["Config", "parse_size"]

ENGINES = ("memory",)
_PLANNED_ENGINES = {"btree": "M1", "lsm": "M8"}
_NAIVE_POLICIES = ("reject", "utc")
_MAX_DEPTH_CAP = 500  # keeps recursive encoders well inside Python's recursion limit

_SIZE_RE = re.compile(r"\s*(\d+)\s*([KMGT]i?B|B)?\s*", re.IGNORECASE)
_UNITS = {
    "b": 1,
    "kb": 10**3,
    "mb": 10**6,
    "gb": 10**9,
    "tb": 10**12,
    "kib": 2**10,
    "mib": 2**20,
    "gib": 2**30,
    "tib": 2**40,
}


def parse_size(value: int | str) -> int:
    """Parse ``16MiB``, ``512KB``, ``1024`` or an int into a byte count."""
    if isinstance(value, bool):
        raise ConfigurationError(f"invalid size {value!r}")
    if isinstance(value, int):
        if value < 0:
            raise ConfigurationError(f"size must not be negative: {value}")
        return value
    if isinstance(value, str):
        match = _SIZE_RE.fullmatch(value)
        if match:
            number, unit = match.groups()
            return int(number) * _UNITS[(unit or "B").lower()]
    raise ConfigurationError(f"invalid size {value!r}; use e.g. 16MiB, 512KB or 1024")


def _parse_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ConfigurationError(f"expected an integer, got {value!r}")
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ConfigurationError(f"expected an integer, got {value!r}") from None


def _parse_str(value: Any) -> str:
    if not isinstance(value, str):
        raise ConfigurationError(f"expected a string, got {value!r}")
    return value


# (section, key) in senorita.toml -> (Config field, parser)
_SCHEMA: dict[tuple[str, str], tuple[str, Callable[[Any], Any]]] = {
    ("storage", "engine"): ("engine", _parse_str),
    ("limits", "max_record_size"): ("max_record_size", parse_size),
    ("limits", "max_nesting_depth"): ("max_nesting_depth", _parse_int),
    ("data", "naive_datetime"): ("naive_datetime", _parse_str),
}


@dataclass(frozen=True, slots=True)
class Config:
    """Validated, immutable configuration of one cluster."""

    engine: str = "memory"
    max_record_size: int = 16 * 2**20
    max_nesting_depth: int = 100
    naive_datetime: Literal["reject", "utc"] = "reject"

    def __post_init__(self) -> None:
        if self.engine not in ENGINES:
            planned = _PLANNED_ENGINES.get(self.engine)
            hint = f" (planned for milestone {planned})" if planned else ""
            raise ConfigurationError(
                f"unknown or unavailable engine {self.engine!r}{hint}; available: {ENGINES}"
            )
        if self.max_record_size <= 0:
            raise ConfigurationError("max_record_size must be positive")
        if not 1 <= self.max_nesting_depth <= _MAX_DEPTH_CAP:
            raise ConfigurationError(f"max_nesting_depth must be between 1 and {_MAX_DEPTH_CAP}")
        if self.naive_datetime not in _NAIVE_POLICIES:
            raise ConfigurationError(f"naive_datetime must be one of {_NAIVE_POLICIES}")

    @classmethod
    def load(
        cls,
        path: str | os.PathLike[str] | None = None,
        *,
        env: Mapping[str, str] | None = None,
        **overrides: Any,
    ) -> Config:
        """Build a config from defaults, a TOML file, environment variables and overrides."""
        values: dict[str, Any] = {}
        if path is not None:
            values.update(_from_toml(Path(path)))
        if env is not None:
            values.update(_from_env(env))
        known = {f.name for f in fields(cls)}
        for name, value in overrides.items():
            if name not in known:
                raise ConfigurationError(f"unknown configuration option {name!r}")
            values[name] = value
        if "max_record_size" in values:
            values["max_record_size"] = parse_size(values["max_record_size"])
        return cls(**values)

    def with_overrides(self, **overrides: Any) -> Config:
        return replace(self, **overrides) if overrides else self


def _from_toml(path: Path) -> dict[str, Any]:
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigurationError(f"cannot read {path}: {exc}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise ConfigurationError(f"invalid TOML in {path}: {exc}") from exc
    values: dict[str, Any] = {}
    for section, table in data.items():
        if not isinstance(table, dict):
            raise ConfigurationError(f"{path}: top-level key {section!r} must be a [section]")
        for key, raw in table.items():
            entry = _SCHEMA.get((section, key))
            if entry is None:
                # Options from later milestones (durability, server...) are accepted but
                # ignored, so a full senorita.toml from the readme still loads.
                warnings.warn(
                    f"{path}: option [{section}].{key} is not supported in this version; ignored",
                    stacklevel=3,
                )
                continue
            name, parser = entry
            values[name] = parser(raw)
    return values


def _from_env(env: Mapping[str, str]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for var, raw in env.items():
        if not var.startswith("SENORITA_") or "__" not in var:
            continue  # e.g. SENORITA_ADMIN_PASSWORD is not configuration
        section, _, key = var.removeprefix("SENORITA_").lower().partition("__")
        entry = _SCHEMA.get((section, key))
        if entry is None:
            warnings.warn(
                f"environment variable {var} is not a known option; ignored", stacklevel=3
            )
            continue
        name, parser = entry
        values[name] = parser(raw)
    return values
