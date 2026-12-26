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
    AsyncGroups,
    AsyncSelection,
    AsyncTransaction,
    open_async,
)
from .backup import (
    BackupInfo,
    RestoreResult,
    list_backups,
    prune_backups,
    restore,
    verify_backup,
)
from .cluster import CloudSyncWarning, Cluster, open_cluster
from .collection import Collection
from .compaction import CompactReport
from .cursor import Cursor
from .database import Database
from .doctor import Finding
from .encryption import (
    ClusterEncryption,
    Encryption,
    NoRecoveryKeyWarning,
    UnencryptedClusterWarning,
    generate_key,
)
from .integrity import Problem, RepairReport, SalvageReport, salvage
from .main import db, open_database
from .migrations import AppliedMigration, Migration
from .records import Record
from .results import DeleteResult, InsertManyResult, InsertOneResult, ReturnDocument, UpdateResult
from .selection import Groups, Selection
from .transaction import Transaction

__all__ = [
    "AggregationCursor",
    "AppliedMigration",
    "AsyncAggregationCursor",
    "AsyncCluster",
    "AsyncClusterEncryption",
    "AsyncCollection",
    "AsyncCursor",
    "AsyncDatabase",
    "AsyncGroups",
    "AsyncSelection",
    "AsyncTransaction",
    "BackupInfo",
    "CloudSyncWarning",
    "Cluster",
    "ClusterEncryption",
    "Collection",
    "CompactReport",
    "Cursor",
    "Database",
    "DeleteResult",
    "Encryption",
    "Finding",
    "Groups",
    "ImportResult",
    "InsertManyResult",
    "InsertOneResult",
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
    "UnencryptedClusterWarning",
    "UpdateResult",
    "db",
    "generate_key",
    "list_backups",
    "open_async",
    "open_cluster",
    "open_database",
    "prune_backups",
    "restore",
    "salvage",
    "verify_backup",
]
