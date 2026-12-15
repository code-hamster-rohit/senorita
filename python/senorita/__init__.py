"""Senorita: a modular, lightweight, secure NoSQL database library for Python.

::

    import senorita

    with senorita.open("./data", create=True) as cluster:
        products = cluster["shop"]["products"]
        products.insert_one({"name": "Laptop", "price": 999.0})
        print(products.find_one(senorita.F.price < 1000))

The same from ``asyncio``::

    async with senorita.open_async("./data", create=True) as cluster:
        products = cluster["shop"]["products"]
        await products.insert_one({"name": "Laptop", "price": 999.0})
"""

from . import ejson
from .client import (
    AppliedMigration,
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncTransaction,
    BackupInfo,
    CloudSyncWarning,
    Cluster,
    Collection,
    CompactReport,
    Cursor,
    Database,
    DeleteResult,
    Encryption,
    Finding,
    ImportResult,
    InsertManyResult,
    InsertOneResult,
    Migration,
    NoRecoveryKeyWarning,
    Problem,
    RepairReport,
    RestoreResult,
    ReturnDocument,
    SalvageReport,
    Transaction,
    UnencryptedClusterWarning,
    UpdateResult,
    generate_key,
    list_backups,
    open_async,
    open_cluster,
    prune_backups,
    restore,
    salvage,
    verify_backup,
)
from .config import Config
from .errors import *  # noqa: F403
from .errors import __all__ as _error_names
from .ids import uuid7
from .logs import JsonFormatter, request_id
from .query import ASC, DESC, Condition, F, Literal, Trusted, literal, trusted

__version__ = "0.0.1"

open = open_cluster

__all__ = [
    "ASC",
    "DESC",
    "AppliedMigration",
    "AsyncCluster",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncTransaction",
    "BackupInfo",
    "CloudSyncWarning",
    "Cluster",
    "Collection",
    "CompactReport",
    "Condition",
    "Config",
    "Cursor",
    "Database",
    "DeleteResult",
    "Encryption",
    "F",
    "Finding",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
    "JsonFormatter",
    "Literal",
    "Migration",
    "NoRecoveryKeyWarning",
    "Problem",
    "RepairReport",
    "RestoreResult",
    "ReturnDocument",
    "SalvageReport",
    "Transaction",
    "Trusted",
    "UnencryptedClusterWarning",
    "UpdateResult",
    "__version__",
    "ejson",
    "generate_key",
    "list_backups",
    "literal",
    "open",
    "open_async",
    "open_cluster",
    "prune_backups",
    "request_id",
    "restore",
    "salvage",
    "trusted",
    "uuid7",
    "verify_backup",
    *_error_names,
]
