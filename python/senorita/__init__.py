"""Senorita: a modular, lightweight, secure NoSQL database library for Python.

::

    from senorita import db

    db.products.add(name="Desk lamp", price=35)
    for product in db.products.where(t"price < 200").sort("-price"):
        print(product.name)

The same from ``asyncio``::

    from senorita.asyncio import db

    await db.products.add(name="Desk lamp", price=35)

The methods that are named as in pymongo work as well, and so do several databases
in one folder::

    import senorita

    with senorita.open_cluster("./data", create=True) as cluster:
        products = cluster["shop"]["products"]
        products.insert_one({"name": "Laptop", "price": 999.0})
        print(products.find_one(senorita.F.price < 1000))
"""

from . import (
    asyncio as asyncio,  # not in __all__: a star import would hide Python's own
)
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
    db,
    generate_key,
    list_backups,
    open_async,
    open_cluster,
    prune_backups,
    restore,
    salvage,
    verify_backup,
)
from ._client import (
    open_database as open,  # inside the package, open() stays Python's own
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
    "db",
    "ejson",
    "generate_key",
    "list_backups",
    "literal",
    "new_id",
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
