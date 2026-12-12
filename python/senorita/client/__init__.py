"""Public client objects: Cluster, Database, Collection, Cursor."""

from ._ndjson import ImportResult
from .aggregation import AggregationCursor
from .cluster import CloudSyncWarning, Cluster, open_cluster
from .collection import Collection
from .cursor import Cursor
from .database import Database
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult

__all__ = [
    "AggregationCursor",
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
    "UpdateResult",
    "open_cluster",
]
