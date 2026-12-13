"""Senorita: a modular, lightweight, secure NoSQL database library for Python.

Milestone M0: in-memory engine and the synchronous CRUD API::

    import senorita

    with senorita.open() as cluster:
        products = cluster["shop"]["products"]
        products.insert_one({"name": "Laptop", "price": 999.0})
        print(products.find_one({"price": {"$lt": 1000}}))
"""

from . import ejson
from .client import (
    CloudSyncWarning,
    Cluster,
    Collection,
    Cursor,
    Database,
    DeleteResult,
    ImportResult,
    InsertManyResult,
    InsertOneResult,
    ReturnDocument,
    Transaction,
    UpdateResult,
    open_cluster,
)
from .config import Config
from .errors import *  # noqa: F403
from .errors import __all__ as _error_names
from .ids import uuid7
from .query import ASC, DESC, Literal, literal

__version__ = "0.0.1"

open = open_cluster

__all__ = [
    "ASC",
    "DESC",
    "CloudSyncWarning",
    "Cluster",
    "Collection",
    "Config",
    "Cursor",
    "Database",
    "DeleteResult",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
    "Literal",
    "ReturnDocument",
    "Transaction",
    "UpdateResult",
    "__version__",
    "ejson",
    "literal",
    "open",
    "open_cluster",
    "uuid7",
    *_error_names,
]
