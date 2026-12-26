"""Senorita exception hierarchy (readme, "Errors").

Messages name databases, collections, indexes, fields, operators and types. They
never show a value from a record, a filter, an update or an expression, because
applications log them (plan 8.12). :func:`shown` writes the names.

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
    #: Which of the records that an operation was given it is about, counted from 0.
    _at: tuple[int, ...] = ()

    def __init__(self, message: str = "", *, retryable: bool | None = None) -> None:
        super().__init__(message)
        if retryable is not None:
            self.retryable = retryable


class ConfigurationError(SenoritaError):
    """A setting or an argument cannot be used, or a folder is not what it should
    be."""

    code = 10


class EncryptionKeyError(ConfigurationError):
    """The cluster is encrypted, and the key given does not open it, or none was
    given. Its files may be fine."""

    code = 12


class InvalidOperation(SenoritaError):
    """The call is not possible now: the cluster is closed, the cursor has started,
    the transaction is over..."""

    code = 11


class NetworkError(SenoritaError):
    """Reserved for a server mode, with the two below it. Nothing raises it yet."""

    code = 20


class OperationTimeout(NetworkError):
    """Reserved for a server mode. An operation that takes too long raises
    ``ResourceLimitExceeded``."""

    code = 21
    retryable = True


class CommitOutcomeUnknown(NetworkError):
    """Reserved for a server mode: the connection was lost during a commit, so
    nobody knows whether it happened."""

    code = 22


class AuthenticationError(SenoritaError):
    """Reserved for a server mode."""

    code = 30


class PermissionDenied(SenoritaError):
    """Reserved for a server mode."""

    code = 31


class NotFound(SenoritaError):
    """Something that the call names does not exist, such as an index. Reading
    from a collection that does not exist is no error: there is nothing in
    it."""

    code = 40


class DatabaseNotFound(NotFound):
    """The database to rename does not exist."""

    code = 41


class CollectionNotFound(NotFound):
    """The collection to rename does not exist, or it was dropped while an index
    was being created."""

    code = 42


class AlreadyExistsError(SenoritaError):
    """What the call would create, or the name it would give, exists already."""

    code = 44


class ValidationError(SenoritaError):
    """The filter, the update, the record or another argument is not valid."""

    code = 50


class DuplicateKeyError(SenoritaError):
    """Another record has this key, or this value of a unique index. ``key``
    holds it."""

    code = 51

    def __init__(self, message: str = "", *, key: Any = None) -> None:
        super().__init__(message)
        self.key = key


class TransactionError(SenoritaError):
    """Base class of what stops a transaction."""

    code = 60


class WriteConflict(TransactionError):
    """Another commit was first to write something that the transaction wrote.
    Nothing of the transaction was written. Run it again, on the records as they
    are now: ``run_transaction()`` does that, and single operations do it by
    themselves."""

    code = 61
    retryable = True


class TransactionTooLarge(TransactionError):
    """The transaction would write more than ``max_write_set``. The operation that
    raised it wrote nothing."""

    code = 62


class TransactionExpired(TransactionError):
    """The transaction was open for longer than ``max_txn_duration`` and was rolled
    back, or nobody read the cursor for ``cursor_idle_timeout``."""

    code = 63


class ResourceLimitExceeded(SenoritaError):
    """The operation reached a limit, such as its time, its memory, the size of a
    record, or what one commit can hold. The message says which."""

    code = 70


class ClusterLockedError(SenoritaError):
    """The cluster is open already. One process can have it open, once."""

    code = 80


class ReadOnlyError(SenoritaError):
    """Nothing can be written now, because the disk is full, something stored is
    damaged, or a sync failed. ``cluster.health()`` says which."""

    code = 81


class StorageError(SenoritaError):
    """The files could not be read or written."""

    code = 90


class DiskFullError(StorageError):
    """The disk is full."""

    code = 91


class CorruptionError(StorageError):
    """Something stored is damaged. It is never returned as if it were good."""

    code = 92


class IncompatibleFormatError(StorageError):
    """The files are of a format that this version does not read: a newer one
    wrote them, or a build from before 1.0."""

    code = 93


class SenoritaDeprecationWarning(DeprecationWarning):
    """A name or an argument of Senorita's API that a later release removes.

    The message says since which release it is deprecated, in which release
    it goes, and what to use instead (``docs/versioning.md``). Python shows
    a ``DeprecationWarning`` when it comes from ``__main__``, and in test
    runners; to see every one, run with ``-W default::DeprecationWarning``.
    """
