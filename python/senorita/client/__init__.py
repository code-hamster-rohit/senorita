"""Public client objects: Cluster, Database, Collection, Cursor, Transaction,
and their async counterparts."""

from ._ndjson import ImportResult
from .aggregation import AggregationCursor
from .aio import (
    AsyncAggregationCursor,
    AsyncCluster,
    AsyncCollection,
    AsyncCursor,
    AsyncDatabase,
    AsyncTransaction,
    open_async,
)
from .cluster import CloudSyncWarning, Cluster, open_cluster
from .collection import Collection
from .cursor import Cursor
from .database import Database
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult
from .transaction import Transaction

__all__ = [
    "AggregationCursor",
    "AsyncAggregationCursor",
    "AsyncCluster",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncTransaction",
    "CloudSyncWarning",
    "Cluster",
    "Collection",
    "Cursor",
    "Database",
    "DeleteResult",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
    "ReturnDocument",
    "Transaction",
    "UpdateResult",
    "open_async",
    "open_cluster",
]
