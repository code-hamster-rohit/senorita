"""Senorita exception hierarchy (readme section 15).

Messages name databases, collections, indexes, fields, operators and types. They
never show a value from a record, a filter, an update or an expression, because
applications log them (readme 8.12). :func:`shown` writes the names.

Every error carries a stable numeric ``code`` (it will be identical over the wire
once server mode exists) and a ``retryable`` flag. Names avoid Python's built-in
``ConnectionError`` and ``TimeoutError`` so they never shadow them.
"""

from __future__ import annotations

from typing import Any

__all__ = [
    "AlreadyExistsError",
    "AuthenticationError",
    "ClusterLockedError",
    "CollectionNotFound",
    "CommitOutcomeUnknown",
    "ConfigurationError",
    "CorruptionError",
    "DatabaseNotFound",
    "DiskFullError",
    "DuplicateKeyError",
    "EncryptionKeyError",
    "IncompatibleFormatError",
    "InvalidOperation",
    "NetworkError",
    "NotFound",
    "OperationTimeout",
    "PermissionDenied",
    "ReadOnlyError",
    "ResourceLimitExceeded",
    "SenoritaDeprecationWarning",
    "SenoritaError",
    "StorageError",
    "TransactionError",
    "TransactionExpired",
    "TransactionTooLarge",
    "ValidationError",
    "WriteConflict",
]


def shown(name: object) -> str:
    """How a message shows a name: quoted, escaped and cut short, because it can
    come from outside, as a key in a client's JSON. Anything but text is a
    value, so only its type is shown."""
    if not isinstance(name, str):
        return f"a value of type {type(name).__name__}"
    return repr(name) if len(name) <= 80 else repr(name[:77] + "...")


def types_of(*values: object) -> str:
    """What a message says about values that it must not show."""
    return " and ".join(type(value).__name__ for value in values[:4])


class SenoritaError(Exception):
    """Base class of every error raised by Senorita."""

    code: int = 1
    retryable: bool = False

    def __init__(self, message: str = "", *, retryable: bool | None = None) -> None:
        super().__init__(message)
        if retryable is not None:
            self.retryable = retryable


class ConfigurationError(SenoritaError):
    code = 10


class EncryptionKeyError(ConfigurationError):
    """The cluster is encrypted, and the key given does not open it, or none was
    given. Its files may be fine."""

    code = 12


class InvalidOperation(SenoritaError):
    """The call is not allowed in the current state (closed cluster, started cursor...)."""

    code = 11


class NetworkError(SenoritaError):
    code = 20


class OperationTimeout(NetworkError):
    code = 21
    retryable = True


class CommitOutcomeUnknown(NetworkError):
    """The connection was lost during commit; retry only with an idempotency key."""

    code = 22


class AuthenticationError(SenoritaError):
    code = 30


class PermissionDenied(SenoritaError):
    """Denied by RBAC or by the IP access list."""

    code = 31


class NotFound(SenoritaError):
    code = 40


class DatabaseNotFound(NotFound):
    code = 41


class CollectionNotFound(NotFound):
    code = 42


class AlreadyExistsError(SenoritaError):
    """An explicit create or rename targets a name that is already taken."""

    code = 44


class ValidationError(SenoritaError):
    """Bad query, bad update, bad record or validator failure."""

    code = 50


class DuplicateKeyError(SenoritaError):
    """A unique key (``_id`` or a unique index) is already taken."""

    code = 51

    def __init__(self, message: str = "", *, key: Any = None) -> None:
        super().__init__(message)
        self.key = key


class TransactionError(SenoritaError):
    code = 60


class WriteConflict(TransactionError):
    code = 61
    retryable = True


class TransactionTooLarge(TransactionError):
    code = 62


class TransactionExpired(TransactionError):
    code = 63


class ResourceLimitExceeded(SenoritaError):
    """Quota, record size, nesting depth, query time or overload limit hit."""

    code = 70


class ClusterLockedError(SenoritaError):
    """Another process owns the cluster."""

    code = 80


class ReadOnlyError(SenoritaError):
    """Read-only open, disk full or degraded mode."""

    code = 81


class StorageError(SenoritaError):
    code = 90


class DiskFullError(StorageError):
    code = 91


class CorruptionError(StorageError):
    """Stored bytes failed validation. Never silently ignored."""

    code = 92


class IncompatibleFormatError(StorageError):
    """Data written by a newer, unknown format version."""

    code = 93


class SenoritaDeprecationWarning(DeprecationWarning):
    """A name or an argument of Senorita's API that a later release removes.

    The message says since which release it is deprecated, in which release
    it goes, and what to use instead (``docs/versioning.md``). Python shows
    a ``DeprecationWarning`` when it comes from ``__main__``, and in test
    runners; to see every one, run with ``-W default::DeprecationWarning``.
    """
