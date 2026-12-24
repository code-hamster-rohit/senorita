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
from ._client import (
    AppliedMigration,
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncSelection,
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
    Record,
    RepairReport,
    RestoreResult,
    ReturnDocument,
    SalvageReport,
    Selection,
    Transaction,
    UnencryptedClusterWarning,
    UpdateResult,
    generate_key,
    list_backups,
    open_async,
    prune_backups,
    restore,
    salvage,
    verify_backup,
)
from ._client import (
    open_cluster as open,  # one name: the function is open_cluster inside the package
)
from ._config import Config
from ._ids import new_id, uuid7
from ._logs import JsonFormatter, request_id
from ._query import ASC, DESC, Condition, F, Literal, Trusted, literal, trusted
from .errors import *  # noqa: F403
from .errors import __all__ as _error_names

__version__ = "1.0.0"

__all__ = [
    "ASC",
    "AppliedMigration",
    "AsyncCluster",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncSelection",
    "AsyncTransaction",
    "BackupInfo",
    "CloudSyncWarning",
    "Cluster",
    "Collection",
    "CompactReport",
    "Condition",
    "Config",
    "Cursor",
    "DESC",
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
    "Record",
    "RepairReport",
    "RestoreResult",
    "ReturnDocument",
    "SalvageReport",
    "Selection",
    "Transaction",
    "Trusted",
    "UnencryptedClusterWarning",
    "UpdateResult",
    "__version__",
    "ejson",
    "generate_key",
    "list_backups",
    "literal",
    "new_id",
    "open",
    "open_async",
    "prune_backups",
    "request_id",
    "restore",
    "salvage",
    "trusted",
    "uuid7",
    "verify_backup",
    *_error_names,
]
