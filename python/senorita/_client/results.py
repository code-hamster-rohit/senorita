"""Results returned by write operations."""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Any

__all__ = ["DeleteResult", "InsertManyResult", "InsertOneResult", "ReturnDocument", "UpdateResult"]


@dataclass(frozen=True, slots=True)
class InsertOneResult:
    inserted_id: Any


@dataclass(frozen=True, slots=True)
class InsertManyResult:
    inserted_ids: list[Any]


@dataclass(frozen=True, slots=True)
class UpdateResult:
    matched_count: int
    modified_count: int
    upserted_id: Any = None


@dataclass(frozen=True, slots=True)
class DeleteResult:
    deleted_count: int


class ReturnDocument(enum.Enum):
    """Which version ``find_one_and_update`` returns."""

    BEFORE = "before"
    AFTER = "after"
