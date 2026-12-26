"""Results returned by write operations."""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Any

__all__ = ["DeleteResult", "InsertManyResult", "InsertOneResult", "ReturnDocument", "UpdateResult"]


@dataclass(frozen=True, slots=True)
class InsertOneResult:
    """What ``insert_one()`` returns."""

    #: The record's ``_id``: its own, or the one generated for it.
    inserted_id: Any


@dataclass(frozen=True, slots=True)
class InsertManyResult:
    """What ``insert_many()`` returns."""

    #: The ``_id`` of every record, in the order in which they were given.
    inserted_ids: list[Any]


@dataclass(frozen=True, slots=True)
class UpdateResult:
    """What updates and replacements return."""

    #: How many records matched the filter.
    matched_count: int
    #: How many of them are different now.
    modified_count: int
    #: The ``_id`` of the record that an upsert inserted.
    upserted_id: Any = None


@dataclass(frozen=True, slots=True)
class DeleteResult:
    """What ``delete_one()`` and ``delete_many()`` return."""

    #: How many records were deleted.
    deleted_count: int


class ReturnDocument(enum.Enum):
    """Which version of a record ``find_one_and_update()`` and
    ``find_one_and_replace()`` return."""

    #: The one before the change.
    BEFORE = "before"
    #: The one after it.
    AFTER = "after"
