"""Public client objects: Cluster, Database, Collection, Cursor, Transaction,
and their async counterparts."""

from ._ndjson import ImportResult
from .aggregation import AggregationCursor
from .aio import (
    AsyncAggregationCursor,
    AsyncCluster,
    AsyncClusterEncryption,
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
from .encryption import (
    ClusterEncryption,
    Encryption,
    NoRecoveryKeyWarning,
    UnencryptedClusterWarning,
    generate_key,
)
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult
from .transaction import Transaction

__all__ = [
    "AggregationCursor",
    "AsyncAggregationCursor",
    "AsyncCluster",
    "AsyncClusterEncryption",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncTransaction",
    "CloudSyncWarning",
    "Cluster",
    "ClusterEncryption",
    "Collection",
    "Cursor",
    "Database",
    "DeleteResult",
    "Encryption",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
    "NoRecoveryKeyWarning",
    "ReturnDocument",
    "Transaction",
    "UnencryptedClusterWarning",
    "UpdateResult",
    "generate_key",
    "open_async",
    "open_cluster",
]
