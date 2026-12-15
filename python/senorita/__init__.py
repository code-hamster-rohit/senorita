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
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncTransaction,
    CloudSyncWarning,
    Cluster,
    Collection,
    Cursor,
    Database,
    DeleteResult,
    Encryption,
    ImportResult,
    InsertManyResult,
    InsertOneResult,
    NoRecoveryKeyWarning,
    ReturnDocument,
    Transaction,
    UnencryptedClusterWarning,
    UpdateResult,
    generate_key,
    open_async,
    open_cluster,
)
from .config import Config
from .errors import *  # noqa: F403
from .errors import __all__ as _error_names
from .ids import uuid7
from .query import ASC, DESC, Condition, F, Literal, Trusted, literal, trusted

__version__ = "0.0.1"

open = open_cluster

__all__ = [
    "ASC",
    "DESC",
    "AsyncCluster",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncTransaction",
    "CloudSyncWarning",
    "Cluster",
    "Collection",
    "Condition",
    "Config",
    "Cursor",
    "Database",
    "DeleteResult",
    "Encryption",
    "F",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
    "Literal",
    "NoRecoveryKeyWarning",
    "ReturnDocument",
    "Transaction",
    "Trusted",
    "UnencryptedClusterWarning",
    "UpdateResult",
    "__version__",
    "ejson",
    "generate_key",
    "literal",
    "open",
    "open_async",
    "open_cluster",
    "trusted",
    "uuid7",
    *_error_names,
]
