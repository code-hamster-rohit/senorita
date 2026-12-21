# Senorita

> A modular, lightweight, secure NoSQL database library for Python. It **creates** local databases and **manages** them for their whole life. You can embed it in your application like SQLite or run it as a small server.

**Status:** milestones **M0 to M6 are implemented**: the synchronous and `asyncio` APIs for cluster, database, collection and record, on two engines, with multi-record ACID transactions (snapshot isolation), group commit and a relaxed durability mode, secondary indexes, a query planner, aggregation, encryption at rest, protection against operator injection (see the [security guide](docs/security.md)), online backups with restore to any moment, integrity checks, repair and salvage, compaction, records that expire, metrics, logs and migrations (see the [operations guide](docs/operations.md)), NDJSON import/export and [benchmarks](docs/benchmarks.md). Records, keys, filters and projections are handled in Rust, lookups by `_id` skip the planner, query plans are cached, and the log holds the bytes that changed instead of whole pages (see the [M6 design](docs/design/m6-speed.md)). `senorita.open()` keeps data in memory; `senorita.open("./data", create=True)` uses the durable, crash-safe `btree` engine written in Rust (checksummed pages, B+trees, write-ahead log, crash recovery). Everything else in this README is the target design and the build guide. Every feature has a tier (**MVP**, **v1.0**, **Later**) that says when it should land (see [Roadmap](#13-roadmap)).

> **Current limits:** one writing process per cluster (others get `ClusterLockedError`). One write batch or transaction can touch at most `cache_size` worth of pages. A transaction lives at most `max_txn_duration` (60 s by default), and a cursor expires after `cursor_idle_timeout` (10 min by default) without being read. An operation that looks for records may run for `query_timeout` (30 s by default), and a sort may hold `sort_memory_limit` (100 MiB). A durable commit waits for a disk sync, which commits from other threads share (group commit), so one thread's small writes go faster batched with `insert_many` or a transaction, or with `durability="relaxed"`. Queries are planned in Python, and the async API hands every call to a thread and back: about 0.13 ms on the benchmark machine, 0.03 ms a call when many run at once (see the [operations guide](docs/operations.md) for FastAPI).

### Development setup

Needs Windows, Python 3.15+, Rust 1.100+ ([rustup](https://rustup.rs)) and the Visual Studio Build Tools with the C++ workload.

```bash
python -m venv .venv
.venv/Scripts/activate
pip install -e ".[dev]"           # compiles the Rust engine with maturin
pytest                            # HYPOTHESIS_PROFILE=ci pytest runs 500 examples per property
ruff check . && ruff format --check . && mypy
cargo test -p senorita-core       # SENORITA_TEST_SEEDS=200 runs the long randomized crash tests
python benchmarks/pgo.py          # the wheel to deploy, built with PGO (needs: rustup component add llvm-tools)
```

Keep test data out of cloud-synced folders; `senorita.open` warns (`CloudSyncWarning`) when a cluster is inside one. The tests use in-memory clusters and pytest's temporary directories.

### Supported platforms

Senorita supports **Windows only**, on the latest Python and Rust:

| | Supported | Tested in CI |
|---|---|---|
| Operating system | Windows 10 and later | `windows-latest` and `windows-11-arm` |
| Processor | x86-64 and arm64 | both: every test runs on each |
| Python | CPython 3.15 and later, including the free-threaded build | 3.15 and 3.15t |
| Rust (to build from source) | 1.100 and later | latest stable |

Linux and macOS were dropped on 2026-12-13, during M3. Milestones M0–M2 were also tested on them, but they are no longer built or tested there, and the engine's file layer now compiles on Windows only.

---

## Table of contents

1. [Vision and goals](#1-vision-and-goals)
2. [Key design decisions](#2-key-design-decisions)
3. [Why Senorita](#3-why-senorita)
4. [Core concepts](#4-core-concepts)
5. [Quick start (target API)](#5-quick-start-target-api)
6. [Feature catalogue](#6-feature-catalogue)
7. [Architecture](#7-architecture)
8. [Implementation guide](#8-implementation-guide)
9. [Performance strategy](#9-performance-strategy)
10. [Challenges and solutions](#10-challenges-and-solutions)
11. [Testing strategy](#11-testing-strategy)
12. [Project structure](#12-project-structure)
13. [Roadmap](#13-roadmap)
14. [Configuration reference](#14-configuration-reference)
15. [Error model](#15-error-model)
16. [Contributing, security policy and license](#16-contributing-security-policy-and-license)

---

## 1. Vision and goals

Senorita is one library that does two jobs:

- **Create** databases: a cluster (a data directory), databases, collections and records, with their indexes, validators, users, roles and keys.
- **Manage** them afterwards: queries, transactions, access control, backups, encryption, compaction, integrity checks, monitoring and upgrades.

### Design goals, in priority order

When two goals conflict, the higher one wins. A fast database that loses data is useless, so speed comes third.

| # | Goal | What it means in practice |
|---|------|---------------------------|
| 1 | **Correct and durable** | A committed write survives a process crash or power loss. Corruption is always detected and never silently ignored. |
| 2 | **Secure by default** | Nothing is network-exposed or unauthenticated unless you explicitly opt out. Untrusted input cannot become a query operator. Encryption at rest is on when you configure a key, and a new cluster without one warns you. |
| 3 | **Fast** | Matches or beats the best embedded engines **at equal durability settings**, with published and reproducible benchmarks. |
| 4 | **Modular** | Storage engine, codec, auth provider, key provider and transport each sit behind an interface and can be swapped or extended with plugins. |
| 5 | **Lightweight** | `pip install senorita`, no mandatory runtime dependencies besides the compiled core, and a cluster is just a directory you can copy (while it is closed). |
| 6 | **Pythonic** | Sync and async APIs with identical semantics, full type hints and context managers everywhere. |

### Non-goals

These keep the project achievable:

- **Not an analytics (OLAP) engine.** Senorita targets many small reads and writes (OLTP). For heavy analytics, export to DuckDB or Polars.
- **No SQL dialect** in v1. The query language is a document filter (MongoDB-style) plus a Python expression builder.
- **No code execution inside queries.** There is no `$where`, no server-side scripts, no pickle and no `eval`. These features are where most database security holes come from.
- **No sharding in v1.** Replication and failover come after v1.0. Sharding is out of scope until a real need appears.

### What "industry-ready" means (definition of done for v1.0)

- [ ] ACID transactions, crash-safe on power loss, proven by automated crash and fault-injection tests
- [ ] Documented, versioned on-disk format and wire protocol, with compatibility tests against every earlier release
- [ ] Authentication, RBAC, IP access list, TLS, encryption at rest and a tamper-evident audit log
- [ ] Online backup, restore, point-in-time recovery, integrity check and repair
- [ ] Metrics, structured logs, a slow-query log and `explain()` plans
- [ ] Reproducible, published benchmarks against well-known engines
- [ ] Semantic versioning, a deprecation policy and a security disclosure policy
- [ ] Prebuilt wheels for Windows on x86-64 and arm64

---

## 2. Key design decisions

These are the main recommendations behind the rest of this document. Each is explained in [Implementation guide](#8-implementation-guide).

1. **Python on top, Rust underneath.** Pure Python cannot be the fastest database: byte-level work, page management and encryption are 10 to 100 times slower in the interpreter, and the GIL serialises CPU work. The public API, query parsing and orchestration live in Python. Everything that runs once per byte, per page or per record (codec, B+tree, WAL, crypto, compression, filter evaluation) lives in a Rust core built with **PyO3** and **maturin**, and it releases the GIL while it works. This is the same model that `orjson`, `pydantic-core` and Polars use.
2. **Keep a pure-Python reference engine.** It implements the same interface slowly but obviously correctly. It serves as a test oracle (differential testing against the Rust engine) and as a fallback on platforms without wheels.
3. **Embedded first, server optional, one API.** `senorita.open("./data")` runs the engine inside your process. `senorita serve` runs it as a server. `senorita.connect("senorita://...")` returns objects with the same interface. Network features (IP access list, TLS, network authentication) apply to server mode.
4. **A pluggable storage engine behind an ordered key–value interface.** Records, indexes and the catalog are all stored as ordered byte keys. Any engine that offers ordered get, put, delete and scan, plus atomic write batches, can plug in: `memory`, `btree` (default) and `lsm` (later). Optional fast track: implement the interface on a proven engine such as LMDB first, build every layer above it, then swap in the native engine. Users never see the change.
5. **MVCC with optimistic concurrency control.** Readers never block writers and writers never block readers. Transactions buffer their writes privately and validate at commit. There are no long-held locks, so there are no deadlocks. Single-record operations retry internally, and multi-record transactions get a retry helper.
6. **A redo-only write-ahead log.** Uncommitted writes never reach the storage engine, so recovery only replays committed work and never has to undo anything. This removes the hardest part of classic database recovery (the ARIES undo pass).
7. **Group commit for speed with full durability.** Many concurrent commits share one `fsync`. Durable write throughput then scales with concurrency instead of being capped by disk flush latency.
8. **Secure by default.** Server mode binds to localhost, authentication is on, TLS is required off-host, and encryption at rest uses envelope keys. Audit logging is built in, and no pickle or eval is used anywhere.
9. **Stable, versioned formats.** The on-disk format and the wire protocol carry version numbers, change only through a written design record (ADR), and are covered by compatibility tests.

---

## 3. Why Senorita

| Capability | TinyDB | SQLite (+JSON) | LMDB / RocksDB | MongoDB | **Senorita (target)** |
|---|---|---|---|---|---|
| Embedded, no server needed | Yes | Yes | Yes | No | **Yes** |
| Optional server mode | No | No | No | Yes | **Yes** |
| Document model with rich queries | Basic | Through JSON functions | No (key–value only) | Yes | **Yes** |
| Multi-record ACID transactions | No | Yes | Yes | Yes | **Yes** |
| Native asyncio API | No | Third-party | No | Yes | **Yes** |
| Users and RBAC | No | No | No | Yes | **Yes** |
| Encryption at rest | No | Extensions (SEE, SQLCipher) | No | Enterprise or Atlas | **Yes, built in** |
| Audit log | No | No | No | Enterprise | **Yes, built in** |

**Positioning:** the fastest *document* database you can use from Python, embedded or as a server, with the security features that embedded databases usually lack.

---

## 4. Core concepts

### Data hierarchy

```
Cluster        one Senorita instance: a data directory (embedded) or a server process (+ replicas later)
 └─ Database        a namespace: its own collections, role scope, quotas and encryption key
     └─ Collection      a set of records: its own indexes, validator and options (TTL, capped, compression)
         └─ Record          a JSON-like document (a Python dict) with a unique "_id"
```

| Level | Embedded mode | Server mode |
|---|---|---|
| Cluster | A directory such as `./data` | The `senorita serve` process that owns the directory (later, a replica set) |
| Database | A file inside the cluster (`db/<name>.sdb`) | Same |
| Collection | A B+tree inside the database file, plus one tree per index | Same |
| Record | An encoded document stored under its `_id` key | Same |

### Deployment modes

| | Embedded mode | Server mode |
|---|---|---|
| Start | `senorita.open("./data")` | `senorita serve ./data`, then `senorita.connect("senorita://host:7707")` |
| Runs | Inside your Python process | In its own process; clients use TCP+TLS or a named pipe |
| Best for | Apps, scripts, desktop tools, tests, edge devices | Many processes or machines, network access, central security |
| Speed | Fastest (no network hop) | Small network overhead, pipelined requests |
| Security boundary | OS file permissions plus encryption at rest (RBAC guards the API only) | Full: TLS, authentication, RBAC, IP access list, rate limits, audit |

The API is the same in both modes. Code written against an embedded cluster works against a server by changing one line.

---

## 5. Quick start (target API)

> These examples define the API that the implementation must provide. They also double as the first acceptance tests.

### Install

```bash
pip install senorita            # prebuilt wheels for Windows (x86-64, arm64)
pip install "senorita[server]"  # extras for server mode (TLS, metrics endpoint)
```

### Create a cluster, then CRUD

```python
import senorita
from senorita import F

# Creates ./data if missing (create=True), otherwise opens it. It warns that the new
# cluster is not encrypted: see "Encryption at rest" below, or pass encryption="none".
with senorita.open("./data", create=True) as cluster:
    shop = cluster.database("shop")  # or cluster["shop"]; created on first write
    products = shop.collection("products")  # or shop["products"]

    # Create
    res = products.insert_one({"name": "Laptop", "price": 999.0, "tags": ["tech"], "stock": 5})
    print(res.inserted_id)  # UUIDv7 by default (time-ordered)

    products.insert_many(
        [
            {"name": "Mouse", "price": 19.9, "tags": ["tech"], "stock": 50},
            {"name": "Desk", "price": 249.0, "tags": ["home"], "stock": 0},
        ]
    )

    # Read
    laptop = products.find_one({"name": "Laptop"})
    cheap = products.find(F.price < 100, projection={"name": 1, "price": 1}).sort("price").limit(10)
    for record in cheap:
        print(record)

    # Update (atomic per record)
    products.update_one({"name": "Laptop"}, {"$inc": {"stock": -1}, "$set": {"on_sale": True}})
    products.update_many({"stock": 0}, {"$set": {"available": False}})

    # Delete
    products.delete_many({"available": False})
```

### Indexes and query plans

```python
products.create_index("name", unique=True)
products.create_index([("tags", senorita.ASC), ("price", senorita.DESC)])

plan = products.find({"tags": "tech"}).sort("price", -1).explain()
print(plan.winning_index, plan.keys_examined, plan.records_examined)
```

### Filters: `F`, dicts and outside input

`F` writes a filter as a Python expression. A dict works too, and both run the same way.

```python
from senorita import F, trusted

products.find((F.price < 100) & F.tags.contains("tech")).sort(-F.price)
products.find(F.status.in_(["new", "paid"]) & ~F.deleted_at.exists())
products.find(F.items.elem_match((F.sku == "A1") & (F.qty > 1)))

# As a dict. Operators in a dict need trusted().
products.find({"price": trusted({"$lt": 100}), "tags": "tech"})
```

Combine conditions with `&`, `|` and `~`, each side in parentheses. `and`, `or`, `not` and `1 < F.n < 5` raise an error, because Python would silently drop part of the condition.

**Why operators need a mark.** Take `users.find_one({"name": name, "code": code})`, where a client sends both values. If the client sends `{"$ne": ""}` as the code, a database that reads it as an operator matches any code. Senorita refuses it: a plain dict is never read as operators unless your code says so.

| Where the value goes | What to write |
|---|---|
| A plain filter, or any value compared with `F` | Nothing: `{"code": code}` and `F.code == code` are safe as they are |
| An operator you wrote yourself | `F`, or `trusted({"$gt": 18})` around that one dict. A value inside it may still come from outside |
| `$push`, `$addToSet` or `$pull` in an update | The same: `trusted({"$each": [...]})`. For a value from outside, `literal(value)` |
| An aggregation expression such as `$addFields` | **Always `literal(value)`** for outside input: there, the text `"$code"` means the field `code` |

This covers operators only, so check outside input as usual:

- Validate types, for example with Pydantic. `None` matches records that do not have the field.
- Don't let a client choose field names or sort keys, or send a whole filter or update.

`strict_values = false` (section 14) accepts plain operator dicts everywhere, for example while moving code from MongoDB.

### Async API (same semantics as sync)

```python
import asyncio
import senorita


async def main() -> None:
    async with senorita.open_async("./data", create=True) as cluster:
        orders = cluster["shop"]["orders"]
        await orders.insert_one({"user": "u1", "total": 42.0, "status": "pending"})

        async for order in orders.find({"status": "pending"}):
            print(order["_id"])

        # Many concurrent operations are safe: the engine handles concurrency control.
        ids = [o["_id"] async for o in orders.find({"status": "pending"})]
        await asyncio.gather(
            *(orders.update_one({"_id": i}, {"$set": {"seen": True}}) for i in ids)
        )


asyncio.run(main())
```

### In a FastAPI app

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

import senorita


@asynccontextmanager
async def lifespan(app: FastAPI):
    # One process owns a cluster: run the app with a single worker process.
    async with senorita.open_async("./data", create=True) as cluster:
        app.state.orders = cluster["shop"]["orders"]
        yield


app = FastAPI(lifespan=lifespan)


@app.get("/orders/{status}")
async def orders_by_status(status: str) -> list[dict]:
    return await app.state.orders.find({"status": status}, limit=100).to_list()
```

### Transactions

```python
# Snapshot isolation. Commits when the block exits, rolls back on any exception.
with cluster.transaction() as txn:
    accounts = txn["bank"]["accounts"]
    accounts.update_one({"_id": "alice"}, {"$inc": {"balance": -100}})
    accounts.update_one({"_id": "bob"}, {"$inc": {"balance": 100}})


# When two transactions modify the same record, the second one to commit raises
# senorita.WriteConflict. run_transaction re-runs the function for you.
def transfer(txn, src: str, dst: str, amount: int) -> None:
    accounts = txn["bank"]["accounts"]
    if accounts.find_one({"_id": src})["balance"] < amount:
        raise ValueError("insufficient funds")  # rolls back, is not retried
    accounts.update_one({"_id": src}, {"$inc": {"balance": -amount}})
    accounts.update_one({"_id": dst}, {"$inc": {"balance": amount}})


cluster.run_transaction(transfer, "alice", "bob", 100, max_retries=5)

# With an AsyncCluster (from senorita.open_async)
async with cluster.transaction() as txn:
    await txn["bank"]["accounts"].update_one({"_id": "alice"}, {"$inc": {"balance": -5}})
```

### Encryption at rest

```python
cluster = senorita.open("./data", create=True, encryption=senorita.Encryption("keyring"))
print(cluster.encryption.create_recovery_key())  # once: write it down, keep it elsewhere
```

Everything is encrypted before it reaches the disk. With `"keyring"`, only the Windows account that created the cluster can open it, on the same machine. The recovery key opens it if either is lost. A passphrase or a key in an environment variable works too.

An existing cluster is encrypted with `cluster.encryption.enable(...)`, and keys can be changed while it is in use. The [security guide](docs/security.md) helps you choose, and says what is not protected.

### Users and roles (planned, M8+)

```python
import os
import senorita

cluster = senorita.open(
    "./secure-data",
    create=True,
    encryption=senorita.Encryption("keyring"),
    auth=senorita.Credentials("admin", os.environ["SENORITA_ADMIN_PASSWORD"]),
)

admin = cluster.admin
admin.create_role(
    "order_analyst",
    privileges=[senorita.Privilege(db="shop", collection="orders", actions={"find", "aggregate"})],
)
admin.create_user(
    "alice",
    password=os.environ["ALICE_PASSWORD"],
    roles=["order_analyst", senorita.roles.read_write("crm")],
    allowed_ips=["10.0.0.0/8"],  # enforced in server mode
)
```

### Server mode and network access

```bash
senorita init ./data --admin-user admin       # asks for a password, creates keys and a recovery key
senorita serve ./data \
  --bind 0.0.0.0:7707 \
  --tls-cert certs/server.pem --tls-key certs/server.key \
  --ip-allow 10.0.0.0/8 --ip-allow 192.168.1.0/24 \
  --ip-deny 10.13.0.0/16
```

```python
import os
import senorita

client = senorita.connect(
    "senorita://alice@db.internal:7707/?tls=true", password=os.environ["SENORITA_PASSWORD"]
)
orders = client["shop"]["orders"]  # same API as embedded mode
```

### Backup, restore and maintenance

```python
cluster.backup("E:/backups/2026-12-10")  # online and consistent; writes keep flowing
cluster.backup("E:/backups/2026-12-11", incremental=True)  # only what changed since
senorita.verify_backup("E:/backups/2026-12-11", drill=True)  # restore it once, and check all of it

# The newest state, or with until= any moment since the first backup
senorita.restore(
    "E:/backups", "./restored", archive="E:/archive", until="2026-12-11T10:14:00+05:30"
)

cluster.check(deep=True)  # every page, index and record
cluster.repair()  # whatever can be fixed without losing anything
cluster.compact()  # make the data file smaller, online
cluster.health(), cluster.metrics(), cluster.doctor()
```

The [operations guide](docs/operations.md) explains all of it, with a schedule, restore drills and what to watch. The command line comes later (M8+):

```bash
senorita shell ./data                    # interactive REPL
senorita stats ./data
senorita check ./data --deep             # verify checksums, indexes and catalog
senorita compact ./data
senorita export ./data shop.products --format ndjson > products.ndjson
senorita import ./data shop.products products.ndjson
```

---

## 6. Feature catalogue

Tiers: **MVP** is the first usable release, **v1.0** is industry-ready, **Later** comes after 1.0.

### 6.1 Storage and durability

| Feature | What it gives you | Tier |
|---|---|---|
| Pluggable storage engines | `memory` (tests, caches), `btree` (default, read-optimised), `lsm` (write-heavy) behind one interface | MVP (`memory`, `btree`), Later (`lsm`) |
| Write-ahead log (WAL) | Committed data survives crashes; writes are sequential and fast | MVP |
| Durability modes | `group` (the default: every commit is durable when it returns, and concurrent commits share one `fsync`) and `relaxed` (commits return once written, and the log is synced every `sync_interval`, 100 ms by default: a crash of the process loses nothing, a power loss about that much; for caches and logs) | MVP |
| Automatic crash recovery | WAL replay when the cluster opens | MVP |
| Page and record checksums | Detect torn writes and bit rot (CRC32C, hardware-accelerated) | MVP |
| Checkpoints | Bounded WAL size and fast restarts | MVP |
| On-disk format versioning | Safe upgrades; refuses to open files written by a newer, unknown format | MVP |
| Compression | LZ4 for speed or Zstd for size, per collection | v1.0 |
| Free-space reuse and online compaction | Files do not grow forever after deletes | v1.0 |
| Large records and blobs | Overflow pages, plus chunked blob storage for large files | v1.0 |
| Read-only open | Open a cluster for reads without taking the writer lock | v1.0 |

### 6.2 Data model

| Feature | What it gives you | Tier |
|---|---|---|
| Cluster, database, collection and record hierarchy | Clear namespaces and permission scopes | MVP |
| Rich types | `str`, `int` (64-bit plus big ints), `float`, `bool`, `None`, `list`, `dict`, `bytes`, `datetime` (UTC), `date`, `Decimal`, `UUID` | MVP |
| `_id` generation | UUIDv7 by default (time-ordered, so new keys land together in the B+tree); custom ids allowed | MVP |
| Schema validation (optional) | Per-collection JSON Schema subset, or a Pydantic, msgspec or dataclass model | v1.0 |
| Typed models (ODM) | `products.find(...)` returns model instances instead of dicts | v1.0 |
| TTL collections | Records expire automatically after a field's time plus a TTL | v1.0 |
| Capped collections | Fixed-size, insertion-ordered collections (logs, queues) | Later |
| Collection options | Compression, validator, TTL and encryption key per collection | v1.0 |

### 6.3 Operations (CRUD) at every level

| Level | Create | Read | Update | Delete | Tier |
|---|---|---|---|---|---|
| **Cluster** | `senorita.open(path, create=True)`, `senorita init` | `stats()`, `list_databases()`, `config` | `configure()`, `encryption.rotate_data_key()`, `upgrade()` | `destroy()` (requires a confirmation token) | MVP |
| **Database** | `cluster.database(name)`, `create_database(name, options)` | `list_collections()`, `stats()` | `rename()`, `set_quota()` | `drop_database(name)` | MVP |
| **Collection** | `create_collection(name, validator=..., ttl=...)`, `create_index()` | `stats()`, `list_indexes()`, `options` | `rename()`, `modify(validator=...)` | `drop()`, `truncate()`, `drop_index()` | MVP |
| **Record** | `insert_one`, `insert_many`, upsert | `find`, `find_one`, `count`, `distinct`, `aggregate` | `update_one`, `update_many`, `replace_one`, `find_one_and_update` | `delete_one`, `delete_many`, `find_one_and_delete` | MVP |
| **Bulk** | `bulk_write([...])`: mixed operations in one round trip, ordered or unordered | | | | v1.0 |

**Query operators (MVP):** comparison `$eq $ne $gt $gte $lt $lte $in $nin`; logical `$and $or $not $nor`; element `$exists $type`; array `$all $elemMatch $size`; `$regex` (linear-time engine, no ReDoS); dot notation for nested fields (`"address.city"`). In a dict, operators on a field need `trusted()`; `F` writes them for you (section 5).

**Update operators (MVP):** `$set $unset $inc $mul $min $max $rename $currentDate`, plus arrays `$push $pull $addToSet $pop` (with `$each`, `$slice`, `$position`).

**Cursors (MVP):** `sort`, `skip`, `limit`, `projection`, `batch_size`, and keyset pagination (`after=` token). `skip` costs O(n); keyset pagination costs O(log n), so prefer it for deep pages.

**Aggregation pipeline (v1.0):** `$match $project $addFields $group $sort $limit $skip $unwind $count $lookup`; `$facet` and window functions come Later.

### 6.4 Indexing

| Feature | Tier |
|---|---|
| Primary clustered index on `_id` | MVP |
| Single-field and compound secondary indexes, ascending or descending | MVP |
| Unique indexes (checked at commit time, so concurrent inserts cannot race) | MVP |
| Multikey indexes on arrays | v1.0 |
| Sparse and partial indexes (`partial_filter={...}`) | v1.0 |
| TTL indexes | v1.0 |
| Background (online) index builds; writes continue during the build | v1.0 |
| Covered (index-only) queries, index hints, index usage statistics | v1.0 |
| Hashed indexes | Later |
| Full-text indexes (tokenisers, stemming, BM25 ranking) | Later |
| Vector indexes for embeddings (HNSW, cosine, dot product, L2) | Later |
| Geospatial indexes | Later |

### 6.5 Transactions and concurrency control

| Feature | Tier |
|---|---|
| Atomic single-record operations, never visible half-done | MVP |
| Multi-record, multi-collection, multi-database ACID transactions | MVP (one writer at a time), v1.0 (concurrent) |
| MVCC snapshot reads: readers never block writers | v1.0 |
| Optimistic concurrency control with first-committer-wins conflict detection | v1.0 |
| Automatic retry: built in for single-record operations, `run_transaction()` for multi-record | v1.0 |
| Isolation levels: `snapshot` (default) and `serializable` | v1.0 (`snapshot`), Later (`serializable`) |
| No deadlocks by design; timeouts on metadata locks | v1.0 |
| Multi-process safety through an OS file lock; extra writer processes are refused with a clear error | MVP |
| Session guarantees in server mode: read-your-writes and causal tokens | Later |

### 6.6 Asynchronous API

| Feature | Tier |
|---|---|
| `asyncio` API that mirrors the sync API: `AsyncCluster`, `AsyncCollection`, async cursors, async transactions | MVP |
| The event loop is never blocked: engine work runs off the loop (Rust thread pool) with the GIL released | MVP |
| Cancellation safety: a cancelled task before commit rolls back; once commit starts, it is shielded and finishes | MVP |
| Backpressure: bounded queues and `max_concurrent_ops` | v1.0 |
| Pipelined, multiplexed requests on one server connection | Later |
| AnyIO and Trio support | Later |

### 6.7 Security

| Area | Feature | Tier |
|---|---|---|
| Authentication | Users with Argon2id password hashes | Later |
| | Network login over TLS only; SCRAM-SHA-256 challenge–response option | Later |
| | API keys (scoped, expiring, revocable) and mutual TLS (client certificates) | Later |
| | Lockout with exponential backoff after failed logins | Later |
| Authorization (RBAC) | Built-in roles: `read`, `readWrite`, `dbAdmin`, `userAdmin`, `clusterAdmin`, `backup`, `restore`, `root` | Later |
| | Custom roles, role inheritance, privileges scoped to cluster, database or collection, deny by default | Later |
| | Record-level security (automatic filters per role) and field redaction | Later |
| Network access | IP access list: CIDR allow and deny lists, IPv4 and IPv6, per-user IP restrictions, hot reload | Later |
| | TLS 1.3 by default, localhost-only default bind, named pipe transport | Later |
| | Rate limiting, connection caps, maximum message size, handshake timeouts | Later |
| Data protection | Encryption at rest (AES-256-GCM or XChaCha20-Poly1305) for pages, WAL, temp files and backups | v1.0 |
| | Envelope keys: OS keyring, passphrase, environment variable or KMS plugin; key rotation | v1.0 |
| | Client-side field-level encryption | Later |
| | Crypto-shredding: delete a key to make a database or collection's data unreadable | Later |
| Accountability | Tamper-evident, hash-chained audit log | Later |
| Hardening | No pickle or eval; operator-injection protection; resource limits; secret redaction in logs | MVP |
| Supply chain | Signed releases (Sigstore attestations; Authenticode once a certificate exists), SBOMs, dependency audits in CI | v1.0 |

### 6.8 Resilience and operations

| Feature | Tier |
|---|---|
| Online full backup and restore with verification | MVP |
| Incremental backups and point-in-time recovery (PITR) | v1.0 |
| `check` (integrity verification) and `repair` / `salvage` tools | v1.0 |
| Graceful degradation: switch to read-only on disk full or detected corruption instead of crashing | v1.0 |
| Disk-full protection: preallocated WAL and reserved space | v1.0 |
| Import and export: NDJSON (extended JSON for special types), CSV, binary dump | MVP (NDJSON), v1.0 (others) |
| Quotas: storage per database, maximum collections, maximum connections per user | v1.0 |
| Observability: metrics, Prometheus endpoint, OpenTelemetry traces, structured logs, slow-query log | v1.0 |
| Background scrubbing: verify checksums of cold data periodically | v1.0 |
| Replication (read replicas) and automatic failover (Raft) | Later |
| Change streams (`collection.watch()`) and triggers | Later |

### 6.9 Developer experience

| Feature | Tier |
|---|---|
| Full type hints (`py.typed`), sync and async parity, context managers | MVP |
| Clear exception hierarchy; every error has `.code` and `.retryable` | MVP |
| Configuration from code, `senorita.toml` and environment variables | MVP |
| In-memory engine and pytest fixtures for fast tests | MVP |
| `senorita` CLI and interactive shell | Later |
| Migrations: versioned changes to indexes, validators and data | v1.0 |
| Plugin system through entry points: engines, codecs, auth and key providers, hooks | v1.0 |
| Wire-protocol specification, so drivers for other languages can exist | Later |

---

## 7. Architecture

### 7.1 Layers

Each layer talks only to the layer directly below it, through an interface. This is what makes Senorita modular: any layer can be replaced or tested alone.

```
 [Server mode only]  transport (TCP+TLS, named pipe)
                       -> IP access list -> rate limiter -> handshake + authentication -> session
                                                     |
                                                     v
 Public API ......... senorita.open / open_async / connect
                      Cluster, Database, Collection, Cursor, Transaction (sync + async)   [Python]
      |
 Security ........... authorizer (RBAC), quotas, resource limits, audit events            [Python + Rust]
      |
 Query layer ........ parse -> validate -> normalise -> plan -> execute
                      update operators, aggregation, cursors, plan cache                  [Python plans, Rust executes]
      |
 Transactions ....... MVCC snapshots, private write sets, OCC validation,
                      commit sequencer + group commit, metadata locks                     [Rust]
      |
 Access methods ..... primary tree, secondary indexes, catalog, TTL reaper, FTS/vector    [Rust]
      |
 Engine interface ... ordered key-value: get / put / delete / scan / atomic batch / snapshot
      |                 +-- memory engine   +-- btree engine (default)   +-- lsm engine (later)
      |
 Storage core ....... pager + buffer pool, B+tree, WAL, checkpointer, compactor           [Rust]
      |
 Page transforms .... checksums -> compression -> encryption (AEAD)                       [Rust]
      |
 VFS ................ files, fsync, locks, preallocation, directory sync                  [Rust]
                      (swappable: fault-injecting VFS for tests, encrypted VFS, in-memory VFS)
```

The **VFS (virtual file system) layer** is small but essential. Every disk operation goes through it, so tests can inject crashes, torn writes, `fsync` failures and disk-full errors exactly where they want. It also hides the differences between Windows, Linux and macOS.

### 7.2 On-disk layout

> **Layout today:** `data.sdb` (all pages: catalog, collections and a directory of trees), `wal/*.wal`, `LOCK` and `LOCK.owner`, plus an optional `senorita.toml`. An encrypted cluster also has `KEYS`, its keys in encrypted form, and a second copy, `KEYS.bak`. While a cluster is being created, its data file is called `data.sdb.new`, so one that was interrupted is never mistaken for a whole one. The per-database files, keys and audit directories below are the target layout for later milestones.

```
data/                              one cluster
|-- CLUSTER                        magic bytes, format version, cluster id, KDF salt/params, checksum
|-- LOCK                           OS-locked file: owner PID, hostname, boot id, start time
|-- senorita.toml                  optional configuration
|-- catalog.sdb                    system catalog: databases, collections, indexes, users, roles, settings
|-- keys/
|   `-- <db>.key                   data-encryption keys, wrapped (encrypted) by the master key; never plaintext
|-- wal/
|   |-- 000000000001.wal           fixed-size, preallocated segments (default 64 MiB)
|   `-- 000000000002.wal
|-- db/
|   |-- shop.sdb                   one file per database: a B+tree per collection and per index
|   `-- crm.sdb
|-- audit/
|   `-- 2026-12-10.audit           hash-chained audit events (JSON lines)
`-- tmp/                           spill files for large sorts and index builds (encrypted when encryption is on)
```

Why this layout:

- **One WAL per cluster** makes transactions across databases atomic: one commit record covers all of them.
- **One file per database** limits the damage if a file is corrupted, allows a key per database, and makes `drop_database` instant (delete one file).
- **Collections and indexes as trees inside the database file** avoid running out of file handles with thousands of collections.
- **The catalog is itself a Senorita tree**, so schema changes (DDL) are transactional and recoverable like data.

### 7.3 Life of a write: `insert_one(doc)`

1. **API (Python):** check arguments and resolve the collection handle (cached).
2. **Authorise:** the session's precomputed privilege set allows `insert` on `shop.products`, or the call fails with `PermissionDenied` before any work is done.
3. **Encode (Rust):** validate types, enforce size and depth limits, generate the `_id` (UUIDv7), run the collection validator if one is set, encode to the binary record format.
4. **Transaction:** begin an implicit single-record transaction and take a snapshot timestamp. Put the primary-tree entry and one entry per secondary index into the private write set.
5. **Commit:** send the write set to the commit sequencer, which checks conflicts (write–write and unique keys), assigns a commit timestamp and appends one WAL record for the whole batch.
6. **Group commit:** one `fsync` covers every transaction that arrived meanwhile. After it returns, each waiting caller is told "committed".
7. **Apply:** the changes are applied to pages in the buffer pool, which marks them dirty. The checkpointer writes them to the data file later, in the background.
8. **Return** an `InsertOneResult` to the caller. In async mode, the awaiting coroutine resumes.

### 7.4 Life of a read: `find(filter).sort(...).limit(n)`

1. Parse the filter into a validated AST, normalise it, and look up the plan cache by query *shape* (fields and operators, not values).
2. The planner picks an access path: a point lookup, an index range scan, or a collection scan.
3. The executor runs in Rust over a snapshot timestamp. It walks the B+tree, skips versions not visible to the snapshot, evaluates the filter on **encoded bytes** without building Python objects, and keeps a top-K heap when `sort` plus `limit` is used.
4. Matching records are projected and converted to Python dicts **in batches**, so the Python–Rust boundary is crossed once per batch instead of once per record.
5. The cursor yields records. In server mode, batches stream over the connection, and `get_more` requests fetch the next batch.

---

## 8. Implementation guide

How to build each subsystem: the design to use, why, and the traps to avoid.

**Subsections:** 8.1 Language strategy · 8.2 Engine interface and key encoding · 8.3 Record format · 8.4 Pager, buffer pool and B+tree · 8.5 WAL, checkpoints and recovery · 8.6 Transactions and MVCC · 8.7 Concurrency and locking · 8.8 Async API · 8.9 Indexes · 8.10 Query engine · 8.11 Aggregation · 8.12 Security · 8.13 Server mode and wire protocol · 8.14 Backups and data movement · 8.15 Replication · 8.16 Observability · 8.17 CLI

### 8.1 Language strategy: Python API, Rust core

| Lives in Python | Lives in Rust (`senorita-core`) |
|---|---|
| Public API and its sync and async variants | Record codec and key encoding |
| Argument checking and friendly errors | Pager, buffer pool, B+tree, WAL, checkpoints, compaction |
| Query parsing and planning (v1; can move to Rust later) | Query execution: scans, filters on raw bytes, sort, top-K, aggregation |
| Configuration, CLI, plugins, ODM | MVCC, OCC validation, commit sequencer, group commit |
| Server orchestration in the MVP | Crypto, compression, checksums, TLS (rustls) |

Rules for the boundary:

- **Release the GIL for real work, not for tiny calls.** Commits, scans and anything that may wait release it, so other Python threads keep running and several threads use the engine in parallel. Small reads keep it: releasing the GIL for a few microseconds costs more than the read, and doing it in a loop can starve other threads (found in M3 step 3).
- **Cross the boundary rarely.** Use batch APIs and cursors that fetch hundreds of records per call. One crossing costs roughly a microsecond, so a per-record crossing would erase the Rust advantage.
- **Rust must not panic across the boundary.** Map every error to a typed Python exception.
- **Build:** `maturin` produces the wheels. The release workflow (`.github/workflows/release.yml`, [docs/releases.md](docs/releases.md)) builds them with PGO for Windows on x86-64 and arm64, each on its own processor, one per CPython version, with and without the GIL. Stable-ABI (`abi3`) wheels were measured 1–6% slower, so the wheels are version-specific (M7 design, step 5).
- **Keep the pure-Python reference engine** (`senorita/storage/reference.py`). Every operation-level test runs against both engines, and their results must be identical. This is how you catch subtle bugs in the fast path.

**Optional fast track.** Implement `StorageEngine` (section 8.2) on top of LMDB, a proven ordered key–value store with ACID transactions. You can then ship a working MVP and build the query, security and server layers first, and develop the native `btree` engine in parallel before swapping it in. Data written by the LMDB-backed MVP can be migrated with `senorita export` and `senorita import`.

### 8.2 Storage engine interface and key encoding

Everything above the engine is expressed as ordered byte keys. The interface stays small, so engines are easy to write and to swap.

```python
class StorageEngine(Protocol):
    def snapshot(self) -> Snapshot: ...  # a registered read view of the newest commit
    def commit(
        self, batch: WriteBatch, read_ts: int | None, *, sync: bool | None = None
    ) -> int: ...
    def vacuum_step(self, budget: int) -> bool: ...  # forget versions no snapshot can read
    def checkpoint(self) -> None: ...
    def close(self) -> None: ...


class Snapshot(Protocol):
    ts: int  # every read sees the database as of this commit

    def get(self, tree: TreeId, key: bytes) -> bytes | None: ...
    def scan(
        self, tree: TreeId, lo: bytes | None, hi: bytes | None, *, reverse: bool = False
    ) -> Iterator[tuple[bytes, bytes]]: ...
    def release(self) -> None: ...
```

> **Status (M3):** this is interface version 2 (`python/senorita/storage/base.py`). `commit(batch, read_ts)` fails with `WriteConflict` if a commit after `read_ts` wrote one of the batch's keys (first committer wins); `sync` chooses group or relaxed durability for one commit. Both engines pass one shared test suite. Backups join the interface with M5.

**How data maps onto keys:**

| Tree | Key | Value |
|---|---|---|
| Primary (one per collection) | `enc(_id) + enc_inverted(commit_ts)` | encoded record (or a tombstone) |
| Secondary index | `enc(field values...) + enc(_id)` | empty, or covered fields |
| Unique index | `enc(field values...)` | `enc(_id)` |
| Catalog | `enc(("collection", db, name))` | collection metadata |

The commit timestamp is stored inverted (`MAX - ts`), so the newest version of a record sorts first: a lookup is one seek that lands on the latest version. This versioned-key design (used by CockroachDB, TiKV and Badger) makes MVCC work identically on every engine.

**Order-preserving ("memcomparable") encoding.** Index keys must sort correctly by plain byte comparison, so the B+tree never needs to decode a key to compare it.

- Each value starts with a **type tag** byte. The tags define one documented cross-type order, for example: `null < numbers < strings < dicts < lists < bytes/UUID < bool < datetime` (the same order MongoDB uses).
- **Numbers** of all kinds (`int`, `float`, `Decimal`, big ints) share one canonical encoding (sign, exponent, then mantissa digits), so `1 == 1.0` and `2**53 + 1 > 2.0**53` both compare correctly. Encoding ints and floats separately is a classic bug: int 2^53+1 and float 2^53 end up out of order.
- **Strings** are UTF-8, with `0x00` escaped as `0x00 0xFF` and a `0x00 0x01` terminator, so `"ab" < "abc"` and compound keys never bleed into each other.
- **Descending** index fields invert every byte.
- **Collation** (case-insensitive or locale-aware order) stores an ICU sort key instead of raw UTF-8. Tier: Later.

### 8.3 Record format (codec)

Never use `pickle` (loading a pickle can run arbitrary code), and never use `eval`. Use a custom binary format designed for partial access:

```
[u32 total_len][u8 format_version][u16 field_count]
[field index: (u32 name_hash, u32 offset), sorted by hash]   -> find a field with a binary search, no full decode
[fields in insertion order: name, type tag, value]           -> preserves Python dict order
[u32 crc32c]                                                 -> optional per-record checksum
```

- **Lazy decode:** filters run on raw bytes in Rust, and only matching records are turned into Python objects. Projection pushdown decodes only the requested fields.
- **Limits** (configurable): 16 MiB maximum record size and nesting depth 100. Deeply nested input is a classic way to exhaust the stack (a denial-of-service attack).
- **Types round-trip exactly:** `datetime` is stored as UTC microseconds (naive datetimes are rejected or treated as UTC, as configured), `Decimal` keeps full precision, `bytes` stay bytes.
- **MVP shortcut:** MessagePack through `msgspec` is fast and safe, but it has no field index, so filtering needs a full decode. Start with it, then move to the custom format before v1.0. The format version byte makes that migration possible.

### 8.4 Pager, buffer pool and B+tree

**Pager**
- A file is an array of fixed-size pages: 16 KiB by default, configurable from 4 to 64 KiB when the cluster is created. Larger pages mean a higher B+tree fan-out and better compression.
- Page header: page type, page LSN (the last WAL record that changed the page) and checksum. Every page keeps its last 48 bytes free for encryption: nonce, tag and key number (file format 3, M4).
- The free list tracks free pages for reuse. Online compaction moves live pages toward the start of the file and truncates the tail.

**Buffer pool**
- Has a fixed memory budget (`cache_size = "512MiB"`) and a page table (page id → frame), with pin counts and dirty flags.
- Use **scan-resistant eviction** such as CLOCK-Pro or S3-FIFO. Plain LRU gets flushed by a single full collection scan, which then hurts every other query.
- **WAL rule:** a dirty page may be written to the data file only after the WAL is durable up to that page's LSN.
- **Prefer explicit I/O (`pread`/`pwrite`) to `mmap`.** `mmap` hides I/O errors (they become `SIGBUS` crashes), gives no control over eviction, and on Windows needs a remap whenever the file grows. See *Are You Sure You Want to Use MMAP in Your Database Management System?* (Crotty, Leis and Pavlo, CIDR 2022). An optional `mmap` read path for read-only clusters is fine.

**B+tree**
- **Slotted pages:** a slot array at the front and cells at the back, plus prefix compression for keys.
- Leaves are linked to their siblings for fast range scans in both directions.
- Records larger than about a quarter of a page go to **overflow pages**, so the tree stays dense.
- **Bulk loading:** to build an index, sort the (key, `_id`) pairs (externally if needed), then build the tree bottom-up. This is about 10 times faster than inserting one entry at a time.
- **Concurrency:** use *optimistic lock coupling*. Readers walk down the tree without locks, checking version counters, and retry if a node changed under them. Writers latch only the nodes they modify. Latches are always taken top-down, left-to-right, which prevents deadlocks.

### 8.5 WAL, checkpoints and recovery

> **Status (M1):** implemented in `crates/senorita-core/src/wal/` and `store/`. Two choices differ from the first draft of this section: what a record contains (page images, below) and how recovery tells a torn tail from corruption (see Recovery).

**WAL format**
- Segments (64 MiB by default) are **preallocated**, so appends never change the file's size and a sync has little metadata to write. Each segment starts with a checksummed header that holds the LSN of its first record.
- Record layout: `[u32 length][u32 crc32c][u64 LSN][u8 kind][u32 data key][payload]`. The LSN is a byte position in the whole log, so it keeps growing across segments. With a data key other than 0, the payload is encrypted.
- One WAL record holds the whole commit, so a commit is atomic.

**What a commit record holds (M1):** the **full image of every page the transaction changed**, plus the pager's meta state (page count, free list, roots). Recovery copies the images back in order and never has to understand B+tree operations. Because every image is a whole page, a page torn during a checkpoint is simply overwritten with a good copy, so torn pages need no separate mechanism. Images are zero-run compressed, since slotted pages are often half empty. The cost is that small changes log whole pages; logging only changed bytes is a later optimisation.

> **Status (M6):** a page goes into the log whole only the first time it changes after the checkpoint where replay would start. After that, a commit logs the runs of bytes it changed, with a checksum of the version they apply to, which recovery checks before it patches the page. A change of more than half a page is logged whole. A durable `update_one` now logs about 4 KB instead of 9 KB, and 12 KB instead of 31 KB when it changes an indexed field ([M6 design](docs/design/m6-speed.md), step 7). Commit records have format 2; those of format 1 are still read.

**Why the WAL can be redo-only:** while a transaction is open, every page it changes stays pinned in the buffer pool, together with a copy of its previous contents. So uncommitted changes never reach the data file, and rollback restores the copies in memory. Recovery is "replay everything after the last checkpoint". One consequence: a transaction can touch at most as many pages as the cache holds; beyond that it fails cleanly with a pool-exhausted error.

**Group commit:** the first thread that needs durability becomes the leader. It calls `fsync` once for everything appended so far, while the others wait and then return together. There is no artificial delay: batches grow automatically under load and stay at size 1 when traffic is light.

> **Status (M3):** implemented. A commit appends its record while holding the engine's latch and waits for the sync after releasing it, so readers never wait for the disk, and it becomes visible once durable. Vacuum steps never wait for a sync, and eviction prefers pages whose log record is already durable. `BTreeEngine.stats()` counts `commits` and `wal_syncs`. With `durability="relaxed"`, commits return as soon as they are written, and a background thread syncs the log every `sync_interval`.

**Getting syncs right on Windows**
- **Sync with `FlushFileBuffers`.** It writes the file's data and metadata, and the NTFS log up to them.
- **Directories cannot be synced.** NTFS journals creates, renames and deletes, and a later sync of a file flushes that journal. A new WAL segment is synced right after it is created, which makes its creation durable too. A rename that must be durable on its own (none is on the commit path today) uses `MoveFileEx` with `MOVEFILE_WRITE_THROUGH`.
- **Sync the WAL through a handle of its own.** Windows serializes I/O on a synchronous file handle, so a flush on the handle that appends would hold up every append behind it, and concurrent commits could never share a sync. A flush covers the whole file, whichever handle wrote to it.
- **Treat a failed sync as fatal.** Do not retry: after a failure, the OS may mark the dirty pages clean and drop them, so a retry can "succeed" without the data reaching disk (the PostgreSQL "fsyncgate" lesson of 2018). Stop accepting writes, restart, and recover from the WAL.

**Torn pages:** a crash in the middle of a page write leaves half-old, half-new data on disk. The page checksum detects it, and the full page images in the WAL repair it: the log holds every page that changed since the checkpoint whole, at its first change (see above).

**Checkpoints**
1. Note the current end of the WAL as the checkpoint LSN.
2. Write every dirty page to the data file and sync it. (M1 does this in the foreground; a background, rate-limited checkpointer comes later.)
3. Write the checkpoint LSN to **two alternating meta pages**, each with a checksum and a counter. At startup, the valid meta page with the highest counter wins. This makes the meta-page update atomic without relying on atomic sector writes.
4. Start a fresh WAL segment and delete the older ones, except those that a running backup or the log archive still needs.

> **Status (M5):** a checkpoint runs once the log has `checkpoint_wal_size`, or `checkpoint_interval` (5 minutes) after the last one if something was written. One that fails does not fail the commit that started it, because the log has everything: it shows in `health()` and is tried again. If *syncing the data file* fails, no checkpoint runs any more until the cluster is opened again: the next one would "succeed" and delete the log that can repair the file.

**Recovery**
1. Read the meta pages and find the last checkpoint LSN.
2. Scan the WAL forward from there, checking each record's CRC and LSN, and restore each commit's page images and changed bytes.
3. Stop at the first incomplete or damaged record, and decide which case it is:
   - **In the newest segment:** this is the torn tail of a crash. Unsynced writes can persist out of order, so a valid record *after* a damaged one is also possible here and proves nothing. The tail is erased, and the number of unreadable bytes is reported.
   - **In an older segment:** each segment is fully synced before the next one is created, so damage there is real corruption. Senorita refuses to open with a `CorruptionError` instead of quietly skipping records.
4. Checkpoint, then accept traffic.

### 8.6 Transactions and MVCC

**Model:** snapshot isolation using optimistic concurrency control (OCC).

1. **Begin:** the transaction gets `read_ts`, the latest commit timestamp. Every read sees the database exactly as it was at `read_ts`. Writes committed later are invisible to it.
2. **Execute:** reads go through the snapshot. Writes go into a **private write set**, and reads inside the same transaction see its own writes first (read-your-writes).
3. **Commit:** the write set goes to the commit sequencer (one thread, which keeps validation simple and fast):
   - **Write–write check:** if any key in the write set has a version with `commit_ts > read_ts`, someone else committed first, so raise `WriteConflict` (first committer wins).
   - **Unique-index check:** done here, against committed data plus earlier transactions in the same commit batch. Two concurrent inserts of the same email can never both succeed.
   - Assign `commit_ts`, append to the WAL, apply to the engine, then make the change visible by publishing `commit_ts`.
4. **Abort:** throw away the write set. Nothing reached the engine, so there is nothing to undo.

**Serializable isolation (Later):** snapshot isolation allows *write skew*: two transactions each read what the other writes, and both commit. For `serializable`, also record the **read set**, including scanned key *ranges* to catch phantoms, and at commit abort if anything in it changed after `read_ts`. This is backward OCC validation; Serializable Snapshot Isolation (SSI) is a refinement of it.

**Garbage collection of old versions:** keep a registry of active snapshots. A background vacuum removes versions older than the oldest active `read_ts`, except the newest one, along with tombstones. One long-running reader can therefore pin a lot of history, so:
- report `oldest_snapshot_age` as a metric;
- enforce `max_txn_duration` (default 60 s; the transaction is aborted with a clear error);
- expire cursors left unread for `cursor_idle_timeout` (default 10 min, as in MongoDB). A cursor that keeps being read stays open, however long it lives;
- cap the write-set size (`max_write_set`, default 64 MiB). Larger jobs should use `bulk_write` in chunks.

**Contention without errors for simple operations:** a single-record `update_one` with operators (`$inc`, `$push`, ...) is not a user-visible transaction. If it conflicts, the engine re-reads the record and re-applies the operators internally, so users never see `WriteConflict` for single-record operations. Only explicit multi-record transactions surface it, and `run_transaction()` retries those with jittered exponential backoff.

> **Status (M3):** implemented, with two differences. Validation runs in the engine under its structure latch rather than in a separate sequencer thread. Unique indexes need no separate check: two inserts of the same value write the same index key, so they conflict like any other writes. Single operations retry on a newer snapshot and, after four conflicts, run alone behind a gate. Commits share syncs (group commit, section 8.5), and `durability="relaxed"` lets them return before the sync. Details and tests: [docs/design/m3-transactions.md](docs/design/m3-transactions.md).

### 8.7 Concurrency control and locking

| Level | Mechanism | Why |
|---|---|---|
| Records | OCC with MVCC (no locks) | No deadlocks, and readers never wait |
| B+tree pages | Short latches with optimistic lock coupling | Physical consistency, held for microseconds |
| Collection, database, cluster (DDL) | Multi-granularity metadata locks: IS, IX, S, X | A `drop_collection` must not run while a transaction writes into that collection |
| Processes | OS file lock on `data/LOCK` | Only one process owns a cluster for writing |

- **Metadata locks follow the hierarchy** cluster → database → collection. A write takes IX on the cluster, IX on the database and IX on the collection. A `drop_collection` takes X on that collection only, so other collections keep working.
- **Locks are always taken in the same order**, from the top down, and every wait has a timeout (`lock_timeout`, default 5 s). Together these guarantee no deadlocks.
- **Several processes:** the writer process holds an exclusive OS lock (`LockFileEx`). A second writer gets `ClusterLockedError`, which names the owner's PID and host. The lock file stores a boot id, so a lock left behind by a crash or reboot can be safely broken. For several processes writing at once, use **server mode**: it is the correct design, not a workaround.
- **Thread safety:** `Cluster`, `Database`, `Collection` and `Cursor` factories are thread-safe and should be shared. A `Transaction` object belongs to one thread or task. Using it from two at once raises an error, so misuse is never silent.

> **Status (M3):** the B+tree has one engine-wide structure latch instead of per-page latches: reads share it, and a commit or vacuum step holds it alone only for its in-memory work, never through an `fsync`. There are no metadata locks. DDL is a transactional write like any other, and every write checks its collection's catalog entry, so a write and a concurrent `drop_collection` conflict and one of them retries. Per-page latching and metadata locks may come with M6 if measurements call for them.

### 8.8 Async API

**Implementation path (MVP):** every async method sends the blocking engine call to a dedicated thread pool. The Rust core releases the GIL, so the work really runs in parallel.

```python
class AsyncCollection:
    async def insert_one(self, doc: Mapping[str, Any]) -> InsertOneResult:
        return await self._cluster._run(self._sync.insert_one, doc)  # dedicated executor
```

**Faster path (v1.0):** the Rust core runs its own async runtime (tokio), and its futures are exposed as Python awaitables through `pyo3-async-runtimes`. This avoids a thread hop per operation and gives the server and client one I/O stack.

Rules that keep it correct:
- **Never block the event loop.** No disk I/O, `fsync`, lock waits or CPU-heavy decoding on the loop thread. A CI test runs the async suite with asyncio debug mode and a slow-callback threshold to catch violations.
- **Cancellation:** if the task is cancelled **before** commit starts, roll back. **Once commit has started**, shield it (`asyncio.shield`) so it finishes, then deliver the cancellation. Otherwise the caller cannot know whether the write happened. For network calls where the outcome may still be unknown (a connection lost during commit), raise `CommitOutcomeUnknown` and support **idempotency keys** so a retry is safe.
- **Backpressure:** a per-cluster semaphore (`max_concurrent_ops`) and bounded queues. Under overload, callers wait or get `Overloaded` instead of memory growing without bound.
- **Async cursors** prefetch the next batch while the current one is being consumed.
- **Sync and async parity:** generate both APIs from one definition, or test them with one shared test suite, so their behaviour can never drift apart.

> **Status (M3):** the MVP path is implemented (`python/senorita/_client/aio.py`). `senorita.open_async()` gives an `AsyncCluster` whose classes mirror the sync ones method for method. Each cluster has its own thread pool, whose threads all start while it opens, and a `max_concurrent_ops` semaphore (`[limits]`, default 1024). A cancellation arrives once the work already running in a thread has finished, so a started commit always completes. Async cursors fetch batches of 64 records, doubling up to 1,024, and fetch the next batch while the caller works through the current one. Every test that uses the shared `cluster` fixture also runs through the async API, on an event loop in debug mode. A test fails if a storage engine is called on the loop's thread, however briefly, if a callback keeps the loop's thread computing for over 100 ms, or if one holds the loop for over a second whatever it does (time spent collecting garbage aside). The thread hop costs about 0.17 ms per operation on the benchmark machine, and one event loop tops out near 5,900 operations/s ([docs/benchmarks.md](docs/benchmarks.md)), so the faster path is part of M6.
>
> **Status (M6):** the cluster's threads hand each result straight to the event loop's future, without `run_in_executor`, `wrap_future` or `asyncio.shield`, and the loop takes all the results that are ready at each wakeup. A call costs about 0.13 ms one at a time, and 0.03 ms when 64 run at once ([M6 design](docs/design/m6-speed.md), step 6). The engine is still never called on the loop's thread.

### 8.9 Indexes

- **Same transaction as the data:** index entries are written in the same write set and WAL record as the record itself, so an index can never disagree with the data after a crash. `senorita check` still verifies this.
- **Multikey:** one index entry per array element. In a compound index, at most one indexed field may hold an array in any one record; otherwise the number of entries explodes (the same rule as MongoDB).
- **Partial and sparse:** only records that match the filter get entries. The planner may use a partial index only when the query filter *implies* the index filter.
- **TTL:** a background reaper deletes expired records in small, rate-limited batches. Reads also hide records that have expired but are not yet deleted, so expiry is exact from the caller's point of view.
- **Online builds:**
  1. Register the index in state `building`. From now on, every new write also maintains it.
  2. Scan a snapshot, external-sort the keys, and bulk-load them.
  3. Reconcile with writes that happened during the scan, then flip the index to `ready` under a short collection lock.
  4. The index is used only once it is `ready`. If the build fails (for example a duplicate on a unique index), it is dropped automatically and the error is reported.
- **Statistics:** keep per-index cardinality and a small histogram of key distribution, refreshed in the background, for the planner.

### 8.10 Query engine

> **Status (M2):** the rule-based planner is implemented (`python/senorita/_client/_planner.py`). Plans: `IDHACK` (`_id` points), `IXSCAN` (index ranges, then fetch) and `COLLSCAN` (with a range when the filter bounds `_id`). Every fetched record is checked against the whole filter again, so a plan can only be slower, never wrong. `cursor.explain()` reports the plan and the work done; `hint()` forces a plan (`"$natural"` = full scan).
>
> **Result order:** with `sort()`, results are identical whatever plan runs: ties are always ordered by `_id`. Without `sort()`, order is unspecified (`_id` order for full scans, index order otherwise).
>
> **`$regex`** (and compiled `re.Pattern` values) runs on Rust's `regex` crate: linear-time matching, so no pattern can freeze a query. Backreferences and look-around are refused with a clear error. **Keyset pagination:** `cursor.last_token` → `find(..., after=token)`. Pages in `_id` order seek straight to the next page; other orders skip up to the token for now. Tokens carry the last record's sort values in readable form: don't hand them to untrusted clients if those values are sensitive.
>
> **Streaming (M3):** every query reads one snapshot in growing chunks (64 to 4,096 entries) on both engines, so a `limit` stops early. Index scans fetch each chunk's records with one `get_many` call.

**Pipeline:** parse → validate → normalise → plan → execute.

1. **Parse and validate** the filter dict into a typed AST. Reject unknown operators, values of the wrong type, and too much nesting. A `$` key where a value could stand is an error unless the code wrote it with `F` or marked it with `trusted()` (see operator injection in section 8.12).
2. **Normalise:** flatten nested `$and`, push `$not` inward, turn a one-element `$in` into `$eq`, and merge range conditions on the same field (`$gt: 5` plus `$lt: 10` become one range).
3. **Plan:**
   - **v1, rule-based:** equality on a unique index, then equality on any index, then a range on an index, then an index that provides the requested sort, then a collection scan.
   - **v1.0, cost-based:** estimate rows from the index statistics. When estimates are close, *race* the top candidate plans for a few hundred steps and keep the one that produced results fastest (MongoDB uses the same approach).
   - **Plan cache:** keyed by query *shape*. Entries are invalidated when indexes change, and a plan is re-planned when it performs much worse than when it was cached.
4. **Execute** with batch-at-a-time iterators (vectorised, about 1,000 records per batch, which spreads the per-call overhead). Operators: `IndexScan`, `CollScan`, `Fetch`, `Filter` (on raw bytes), `Project`, `Sort`, `TopK`, `Skip`, `Limit`, `Count`.
   - **Sort** in memory up to `sort_memory_limit` (default 100 MiB); beyond that the query fails with a clear error. Spilling to `tmp/` with an external merge sort comes later.
   - **Covered queries:** when the index holds every field the query needs, skip `Fetch` entirely.
5. **`explain()`** returns the plan tree, the winning and rejected plans, keys and records examined, time per stage, and whether the query spilled to disk.

**Safety limits (M4, implemented):** `query_timeout` per operation, or `timeout=` for one call, stops it cleanly, and a write has then written nothing. `sort_memory_limit` bounds what one sort, `$group`, `distinct` or `$lookup` result holds. `max_in_values` and `max_regex_length` bound lists and patterns. Reads come in chunks of about 4 MiB at most, so big records do not fill the memory. Regex uses Rust's `regex` crate, which guarantees linear-time matching, so a malicious pattern cannot freeze the server (no ReDoS).

### 8.11 Aggregation

> **Status (M2):** `collection.aggregate([...])` is implemented in Python (`python/senorita/_query/aggregate.py`, `expr.py`). Stages: `$match $project $addFields/$set $unset $group $sort $limit $skip $unwind $count $lookup` (equality form). Accumulators: `$sum $avg $min $max $push $addToSet $first $last $count`. Expressions: field paths, `$$ROOT`, `$literal`, arithmetic, `$concat $toLower $toUpper`, `$cond $ifNull`, comparisons, `$and $or $not`, `$size $arrayElemAt $in`. A leading `$match`/`$sort`/`$skip`/`$limit` run as one `find()` and use indexes. `$group` holds up to 1,000,000 groups in memory; the Rust operators, parallel scans and spilling to disk described below come later.

- Each pipeline stage compiles into executor operators. `$match`, `$sort` and `$limit` at the start of a pipeline are pushed down into index scans.
- `$group` uses hash aggregation and spills partitions to disk above the memory limit. The accumulators `$sum $avg $min $max $count $push $addToSet $first $last` are written in Rust.
- `$lookup` (a join) uses an index nested-loop join when the foreign field is indexed, otherwise a hash join that builds on the smaller side.
- Pipelines on large collections can use several cores: each scan range is processed in parallel and the partial aggregates are merged.

### 8.12 Security

#### Authentication

- **Password storage:** Argon2id, using at least the OWASP minimum parameters (19 MiB of memory, 2 iterations, parallelism 1), tuned so a hash takes about 50–100 ms on the target hardware. Store hashes in PHC string format (`$argon2id$v=19$m=...`) so the parameters can be raised later: rehash on the next successful login.
- **Network login:** the client sends its credentials only inside TLS 1.3 or over a local socket, and the server refuses password login on a plaintext TCP connection. SCRAM-SHA-256 (RFC 7677) is available as a challenge–response option; it never sends the password at all, and the server proves its identity too.
- **Sessions:** after login, the server issues a random 256-bit session token, stores only its hash, and ties it to the connection. Tokens are short-lived and invalidated when the user's roles or password change.
- **API keys** look like `sen_<key_id>_<secret>`. Store `SHA-256(secret)`: secrets are 256-bit random values, so a slow hash is not needed. Keys carry scoped roles, an expiry date and a last-used time, and can be revoked.
- **mTLS:** a client-certificate subject or SAN maps to a user.
- **Brute-force defence:** exponential backoff per user and per IP, a temporary lockout after N failures, and an audit event for each failure.
- **No user enumeration:** an unknown user gets the same error and the same timing as a wrong password (verify against a dummy hash). Compare secrets with `hmac.compare_digest`.

#### Authorization (RBAC)

```
Privilege = (resource, actions)
resource  = cluster | db:<name> | db:<name>.coll:<name>      (wildcards allowed: db:*, db:shop.coll:*)
actions   = find insert update delete aggregate createIndex dropIndex
            createCollection dropCollection dropDatabase
            createUser dropUser grantRole revokeRole
            backup restore serverStatus configure rotateKeys ...
Role      = privileges + inherited roles (the role graph must have no cycles)
User      = roles + authentication restrictions (allowed IPs, allowed auth methods)
```

- **Deny by default:** a missing privilege means `PermissionDenied`, and the denial is audited.
- **Fast checks:** at login, flatten the user's role graph into an effective privilege set, compiled into a lookup table keyed by resource, so each operation costs one hash lookup. A catalog version counter invalidates cached sets as soon as roles change.
- **No forgotten checks:** every public method declares its required action with a decorator (`@requires("insert")`). A test walks every public method of `Cluster`, `Database` and `Collection` and fails if any lacks a declaration.
- **No privilege escalation:** you can grant only privileges you hold yourself. A `userAdmin` on `shop` can create users only with roles scoped to `shop`.
- **Record-level security (Later):** a role can carry a filter such as `{"tenant_id": "$$user.tenant"}` that is ANDed into every query it runs, plus a list of fields to redact.
- **Honest limit in embedded mode:** RBAC checks the API calls, but code in the same process, or any OS user who can read the files, can bypass it. Use OS permissions (the library creates the data directory for its own account, administrators and the system only) and encryption at rest. For a real security boundary, use server mode.

#### Network access: IP access list

```toml
[server.ip_access]
allow = ["127.0.0.1/32", "::1/128", "10.0.0.0/8", "192.168.1.0/24"]
deny  = ["10.13.0.0/16"]           # deny always wins over allow
```

- **Evaluation:** an explicit `deny` match rejects. Otherwise an `allow` match accepts. Otherwise reject: when the allow list is not empty, the default is deny.
- **Normalise addresses first:** an IPv4-mapped IPv6 address such as `::ffff:10.13.0.5` must be treated as `10.13.0.5`. Skipping this step is a well-known way to bypass IP filters.
- **Check at `accept()`,** before the TLS handshake and before any session memory is allocated. Rejected connections then cost almost nothing, which also helps against floods.
- **Per-user restrictions** (`allowed_ips` on a user) are checked again after authentication.
- **Proxies:** never trust addresses sent by the client. Accept PROXY protocol v2 headers only from configured, trusted proxy addresses.
- **Hot reload:** `senorita ip-list add ...` or an admin command updates the list atomically without a restart. Each change is audited.
- **Matching speed:** compile the CIDRs into a prefix trie for longest-prefix match, so lookups stay constant-time even with thousands of entries.

#### TLS and transport defaults

- TLS 1.3 only by default (1.2 can be enabled), using `rustls` (memory-safe). Certificates reload without a restart, and expiry is reported as a metric.
- The server binds to `127.0.0.1` by default. Binding to a non-loopback address without TLS and authentication is refused unless `--insecure` is passed, which logs a loud warning at every start.
- The client verifies certificates by default. Turning verification off requires an explicit, loudly named option.
- Abuse limits: connections per IP, maximum message size (default 48 MiB), handshake and authentication timeouts (against slowloris), idle timeouts, and token-bucket rate limits per IP and per user.

#### Encryption at rest

> **Status (M4):** implemented, in `crates/senorita-core/src/crypto/` and between the buffer pool and the files. How to use it is in the [security guide](docs/security.md), and the details and reasons are in [docs/design/m4-security.md](docs/design/m4-security.md).

**Key hierarchy (envelope encryption):**

```
Unlock key   from the Windows account (DPAPI), a passphrase (Argon2id) or an environment variable;
             later also a KMS plugin. The recovery key, kept offline, is a second one
   |  wraps (encrypts)
   v
Master key   random, 256 bits
   |  wraps
   v
Data keys    random, 256 bits, numbered. One per cluster today, one per database later
   |  encrypt
   v
Pages and WAL records (later also temp spill files and backups)
```

- **Cipher:** authenticated encryption (AEAD) only, so tampering is detected, not just hidden.
  - **AES-256-GCM** by default on CPUs with AES instructions. It is the fastest option there.
  - **XChaCha20-Poly1305** otherwise.
- **Nonces are random and 192 bits long,** so a repeat is practically impossible. AES-GCM itself takes 96 bits, too few to choose at random for pages that are rewritten constantly, so half of each nonce first derives a key of its own (the published XAES-256-GCM construction). The first plan was a counter. Restoring an old copy of the folder would restore the counter too, and the same nonce would be used twice, which breaks AES-GCM.
- **Bind ciphertext to its location:** the cluster id, the key number, and the page id or the record's LSN are authenticated with it. An encrypted page or record moved elsewhere is refused. Putting back an older version at the same place is not noticed: that needs a trusted counter outside the folder.
- **Key rotation:**
  - Rotating the master key only re-wraps the data keys: no data is rewritten.
  - Rotating a data key re-encrypts every page while the cluster is in use. Each page stores its key number, so old and new keys coexist until the rotation finishes. A crash in between loses nothing, and the next open goes on.
- **What stays in plaintext:** sizes and positions of pages and log records, key numbers, and the structure of `KEYS`. Nothing of the data.
- **Keys in memory:** keys live only inside the Rust core, in buffers that are locked against swapping where Windows allows it and wiped on drop (`zeroize`). Python only passes a passphrase on, and a function can supply it when it is needed, because Python cannot wipe a `str`.
- **Losing the key means losing the data.** A **recovery key**, shown once and kept offline, opens the cluster as well. A cluster that only one Windows account can open warns at every open until it has one.
- **Libraries:** the RustCrypto crates, checked against published test vectors. Never implement crypto primitives yourself.

#### Audit log

- **Events:** login success and failure, logout, user, role and privilege changes, permission denials, DDL (create or drop of databases, collections and indexes), configuration and IP-list changes, key rotation, backup and restore, server start and stop. Optionally, reads and writes on sensitive collections (filtered or sampled).
- **Format:** JSON lines: `ts, event, user, client_ip, resource, action, outcome, request_id, prev_hash, hash`.
- **Tamper evidence:** `hash = SHA-256(prev_hash || canonical_event)`. Deleting or editing any line breaks the chain, and `senorita audit verify` finds where. Every N minutes, write a checkpoint signed with Ed25519, and optionally forward events to syslog or a SIEM so a copy exists outside the machine.
- **Performance and policy:** writes are buffered and asynchronous, so the hot path does not wait. With `audit.fail_closed = true` (for compliance), operations are refused when the audit log cannot be written.

#### Hardening checklist

- **No code execution:** no `pickle`, `eval`, `exec`, `$where` or server-side scripts anywhere.
- **Operator injection:** this is the NoSQL version of SQL injection. Given `find({"user": name, "password": pw})`, an attacker sends `pw = {"$ne": ""}` and logs in without a password. Defences:
  1. With `strict_values`, the default, a plain dict with `$` keys is refused wherever a value could stand. Code that means an operator writes it with `F` or marks it with `trusted()` (section 5).
  2. `senorita.literal(value)` marks a value as plain data. Aggregation expressions need it for outside input: `"$name"` is a field there, so strict mode cannot help.
  3. Typed models (Pydantic, msgspec) reject a dict where a string is expected.

  > **Status (M4):** implemented. `tests/test_injection.py` sends attacks through every method that takes a filter or an update, and fails if a new method is not covered.
- **Resource limits:** maximum record size, nesting depth, `$in` length, regex length, query time, result batch size, connections and request size. Every limit has a safe default.
- **File safety:** create directories and files owner-only, warn when the data directory is world-writable, and refuse to follow symlinks out of the data directory.
- **Data in errors (M4, implemented):** messages name collections, fields, operators and types, never a stored or queried value, because applications log them. `DuplicateKeyError.key` holds the value for code that needs it.
- **Secrets:** never log passwords, keys or tokens. Connection strings are redacted in logs and exception messages (`senorita://alice:****@host`).
- **Supply chain:** keep dependencies minimal and pinned for builds. CI runs `cargo deny` (the RustSec advisories that `cargo audit` reads, licenses, banned crates and sources; `deny.toml`) and `pip-audit` over the build and development tools. Every file of a release has a Sigstore build-provenance attestation, and each processor's wheels an SBOM (docs/releases.md). Publishing to PyPI with Trusted Publishing and its attestations (PEP 740) can come later.
- **Fuzzing:** fuzz everything that parses untrusted bytes: the record decoder, the query parser, the wire protocol and the file-format reader (section 11).

### 8.13 Server mode and wire protocol

**Transports:** TCP with TLS 1.3, and named pipes. The named pipe is faster than loopback TCP and is protected by Windows access control lists.

**Framing (binary, little-endian):**

```
[u32 length][u8 protocol_version][u8 opcode][u16 flags][u64 request_id][payload: Senorita binary codec]
```

- `request_id` lets many requests share one connection (multiplexing). Responses can come back out of order, so one connection can carry hundreds of concurrent async operations.
- **Handshake:** a client hello (supported protocol versions, features, compression) → a server hello → authentication → session. Version negotiation lets old clients keep working with new servers.
- **Opcodes:** `hello`, `auth`, `crud`, `find`, `get_more`, `kill_cursors`, `begin`, `commit`, `abort`, `admin`, `ping`.
- **Server-side cursors** have ids and idle timeouts, and `get_more` streams batches.
- **Optional frame compression** (LZ4 or Zstd) for remote clients. Leave it off for local sockets.

**Server internals**
- An async I/O front end accepts connections: asyncio plus uvloop in the MVP, tokio in v1.0.
- A bounded worker pool runs engine operations, with admission control (maximum requests in flight).
- **Graceful shutdown:** stop accepting connections, drain in-flight requests within a deadline, checkpoint, release the lock, exit.
- **Admin HTTP endpoint** on a separate port, bound to localhost by default: `/health` (liveness), `/ready` (readiness), `/metrics` (Prometheus).

**Client driver**
- **Connection pool** with minimum and maximum size, health checks and idle eviction.
- **Retries:** reads and idempotent writes are retried with jittered backoff. Writes carry idempotency keys, so a retried write is applied only once.
- **Timeouts** for connect, each operation and the whole call, all explicit.
- **Session consistency:** the client remembers the last commit timestamp it saw, so later reads are guaranteed to observe its own writes, including on replicas later on.
- **Protocol specification** (`docs/protocol.md`), written so that drivers for other languages (Node.js, Go, Rust) can exist.

### 8.14 Backups, restore and data movement

> **Status (M2):** NDJSON import and export are implemented: `collection.export_ndjson(path_or_file, filter=None)` and `collection.import_ndjson(path_or_file, batch_size=1000, mode="insert" | "replace", start_line=1)`, with the extended JSON in `senorita.ejson` (`$date`, `$dateOnly`, `$decimal`, `$binary`, `$uuid`, `$bigint`, `$float`). Exports stream in `_id` order with constant memory and are written to `<path>.partial`, then renamed, so a failed export never leaves a truncated file. Imports go in atomic batches; an error names the line and the `start_line` that resumes. An export running alongside writes sees each record exactly once but is not a point-in-time copy; that is what the backups below are for. The CLI commands come later (M8+).

> **Status (M5):** backups, restore, point-in-time recovery, verification, drills and pruning are implemented as `cluster.backup()`, `senorita.restore()`, `verify_backup()`, `list_backups()` and `prune_backups()`; [docs/operations.md](docs/operations.md) shows how to use them, and the [design](docs/design/m5-reliability.md) how they work. Two things differ from the table: a backup does not need a snapshot, because the copied pages plus the log are what a crash leaves behind, and recovery makes one state of them; and an incremental one copies what changed since the *checkpoint* of the backup it builds on. The binary dump comes later.

| Kind | How it works | Use it for |
|---|---|---|
| **Online physical backup** | Pin a snapshot, copy the data files page by page through the buffer pool, and copy the WAL from the checkpoint up to the snapshot. Writes continue throughout. | Fast full backups and restores |
| **Incremental backup** | Copy only pages whose LSN is newer than the previous backup's LSN (each page records its LSN, so this is cheap) | Frequent, small backups |
| **Point-in-time recovery** | A base backup plus archived WAL segments, replayed up to a chosen timestamp or LSN | Undoing a bad deploy or an accidental `delete_many({})` |
| **Logical dump** | Scan every collection at one snapshot and write records in the Senorita binary format or NDJSON | Moving data between major versions or machines |

- **Every backup has a manifest:** files, sizes, SHA-256 hashes, LSN range, format version and the encryption key id. `senorita verify-backup` checks it.
- **Backups are encrypted** when the cluster is, optionally with a separate backup key.
- **Restore drills:** a scheduled job restores the latest backup to a temporary directory and runs `senorita check`. A backup that has never been restored is not a backup.
- **Retention:** grandfather–father–son (keep N daily, weekly and monthly backups), with automatic pruning.
- **Import and export:**
  - NDJSON uses *extended JSON* for types that plain JSON lacks: `{"$date": "2026-12-10T10:00:00Z"}`, `{"$decimal": "12.50"}`, `{"$binary": "base64..."}`.
  - Both directions stream with constant memory.
  - Imports insert in batches inside transactions and can resume after a failure.

### 8.15 Replication and clustering (Later)

Build this only after the single-node engine is rock solid.

1. **Read replicas:** the primary streams its commit log (committed write batches with their commit timestamps). Replicas apply them in order. Clients choose a read preference (`primary`, `secondary`, `nearest`) and can pass a causal token so they always read their own writes.
2. **Automatic failover with Raft:** use a proven library such as `openraft` for leader election and the replicated log. Do not write consensus from scratch.
   - With write concern `majority`, a commit is acknowledged only after most nodes have it.
   - The Raft **term** acts as a fencing token: a deposed primary cannot accept writes, which prevents split brain.
3. **Change streams** (`collection.watch()`) reuse the same commit log. The resume token is the commit timestamp, so a client can reconnect without missing events.
4. **Sharding:** not planned. Revisit only if users really outgrow one machine.

Test replication with network partitions, clock skew and process pauses, in the style of Jepsen (section 11).

### 8.16 Observability

> **Status (M5):** `cluster.metrics()` and `metrics_text()` (for Prometheus), structured logs through `logging` with `senorita.JsonFormatter` and the context variable `senorita.request_id`, the log of slow operations (`senorita.slow`: the plan and the shape of the filter, but no values), `cluster.health()` and `cluster.doctor()` are implemented. Numbers per collection, connections and tracing come later. See [docs/operations.md](docs/operations.md).

- **Metrics** (`cluster.stats()`, Prometheus `/metrics` in server mode):
  - throughput per operation type;
  - latency histograms (HDR histograms with p50, p95, p99 and p99.9);
  - cache hit ratio and dirty pages;
  - WAL bytes per second and `fsync` latency;
  - checkpoint duration and compaction backlog;
  - transaction commits, conflicts and aborts;
  - oldest snapshot age;
  - connections and authentication failures;
  - disk usage per database and collection.
- **Logs:** structured JSON through the standard `logging` module, with a `request_id` on every line and secrets redacted.
- **Slow-query log:** queries above a threshold (default 100 ms) with their plan summary. Literal values are redacted by default, because they may contain personal data.
- **Tracing:** optional OpenTelemetry spans for API, query, commit and `fsync` stages, installed through the `senorita[otel]` extra.
- **`senorita doctor`:** checks configuration, file permissions, free disk space, clock sanity, whether the data directory is inside a cloud-sync folder (OneDrive, Dropbox, iCloud), antivirus exclusions on Windows, and certificate expiry.

### 8.17 Command-line interface

| Command | Purpose |
|---|---|
| `senorita init <dir>` | Create a cluster: admin user, keys, recovery key |
| `senorita serve <dir>` | Run server mode |
| `senorita shell <dir or uri>` | Interactive REPL with auto-completion |
| `senorita stats`, `senorita doctor` | Inspect health and configuration |
| `senorita check [--deep]`, `senorita repair`, `senorita salvage` | Verify integrity; fix what can be fixed; rescue readable records from a damaged cluster |
| `senorita compact` | Reclaim free space online |
| `senorita backup`, `senorita restore`, `senorita verify-backup` | Backups, restores and backup verification |
| `senorita export`, `senorita import` | NDJSON, CSV and binary dumps |
| `senorita user ...`, `senorita role ...` | Manage users and roles |
| `senorita ip-list add/remove/list` | Manage the IP access list |
| `senorita key rotate` | Rotate the master key or data keys |
| `senorita audit verify` | Verify the audit hash chain |
| `senorita migrate` | Apply versioned migrations |
| `senorita upgrade` | Upgrade the on-disk format, always after an automatic backup |
| `senorita bench` | Run the standard benchmark suite on this machine |

---

## 9. Performance strategy

### 9.1 An honest definition of "fastest"

No engine is fastest at everything. B+trees win reads, LSM trees win writes, and in-memory engines win until the data outgrows RAM. Many "fast" databases are fast because they skip `fsync`. Senorita's goal is precise: **the fastest document database usable from Python, at equal durability, with an engine you can tune per workload**. Every speed claim is published with its method, hardware and durability settings.

### 9.2 Where the speed comes from

| # | Technique | Why it matters |
|---|---|---|
| 1 | **Rust core with the GIL released** | Byte-level work runs 10 to 100 times faster than in the interpreter, and threads really run in parallel |
| 2 | **Few boundary crossings** | Batch APIs and cursors fetch about 1,000 records per Python–Rust call, so fixed overhead is spread out |
| 3 | **Filtering on encoded bytes** | Non-matching records (usually the majority) never become Python objects |
| 4 | **Lazy and partial decoding** | The field index in each record means only the requested fields are decoded; `raw=True` returns lazy record views |
| 5 | **Group commit** | One `fsync` serves many commits. This is the single biggest win for durable write throughput |
| 6 | **Scan-resistant buffer pool** | Full scans do not evict the hot working set |
| 7 | **High-fan-out B+tree** | 16 KiB pages with prefix compression mean fewer levels and fewer reads per lookup |
| 8 | **Optimistic lock coupling** | Readers take no latches, so read throughput scales with cores |
| 9 | **UUIDv7 ids** | New keys append at the right edge of the tree: no random page splits, and the cache stays warm |
| 10 | **Covered queries, top-K sort, keyset pagination** | Avoids fetching, full sorts and O(n) skips |
| 11 | **Plan cache** | No re-planning for repeated query shapes |
| 12 | **LZ4 page compression** | Less I/O. On disk-bound workloads it is often faster than no compression |
| 13 | **Bulk-loaded index builds** | Sorting then building bottom-up is about 10 times faster than inserting entry by entry |
| 14 | **Parallel scans and aggregation** (`rayon`) | Large queries use every core |
| 15 | **Rate-limited background work** | Checkpoints, compaction and vacuum never cause latency spikes |
| 16 | **Hardware-accelerated primitives** | CRC32C, AES-NI and ARMv8 crypto, SIMD UTF-8 validation (`simdutf8`), `xxh3` hashing |
| 17 | **Better allocator and compiler flags** | `mimalloc` in the extension; release builds with LTO, and the wheel to deploy with profile-guided optimisation (PGO, `benchmarks/pgo.py`) |
| 18 | **Modern async I/O** (Later) | IOCP, or I/O rings on recent Windows, through the Rust runtime |
| 19 | **Free-threaded Python support** | On CPython 3.15t+, the Python layer itself scales across threads |
| 20 | **Local transport in server mode** | Named pipes skip the TCP stack for same-machine clients |

### 9.3 Benchmark methodology

- **Harness:** `benchmarks/`, runnable with `senorita bench`. It uses YCSB-style workloads adapted to documents:
  - A: 50% reads, 50% updates
  - B: 95% reads, 5% updates
  - C: read-only
  - D: read the latest records
  - E: short range scans
  - F: read-modify-write

  Also: bulk insert, secondary-index range queries, index builds, aggregations, and concurrent async clients.
- **Compare like with like:**
  - SQLite in WAL mode, with both `synchronous=FULL` and `synchronous=NORMAL` labelled.
  - LMDB and RocksDB through their Python bindings.
  - TinyDB.
  - MongoDB, for server mode only.
  - DuckDB only for scan-heavy analytics, and labelled as such.
- **Report:** throughput **and** p50, p99 and p99.9 latency; warm and cold cache; data sets smaller and larger than RAM; at least 5 runs with variance; hardware, OS, file system and durability settings; the raw results and the scripts.
- **Regressions:** `criterion` (Rust) and `pytest-benchmark` or `asv` (Python) run in CI on fixed hardware. A slowdown above the threshold (for example 5%) fails the build.

### 9.4 Targets for v1.0

These are aspirational. Measure them before claiming them.

> **Baseline (M2, 2026-12-12):** [docs/benchmarks.md](docs/benchmarks.md). Durable writes run at 0.4–0.6× SQLite (`synchronous=FULL`), and reads and queries at 0.09–0.3×. The gap is mostly the Python query layer, not storage: the in-memory engine is nearly as slow on reads. None of the targets below is met yet.
>
> **M3 re-run (2026-12-14), after group commit:** the durable-insert target is met: with 16 writers, Senorita does 5,368 inserts/s against SQLite's 546 (9.8×). Single-threaded workloads stand at 0.16–0.64× SQLite; the other targets are not met yet.
>
> **The async API (2026-12-15):** durable inserts from 16 tasks of one event loop run at 3,200/s, 5.9× SQLite's 16 threads, but at 60% of Senorita's own 16 threads: each operation pays about 0.17 ms for its thread hop.

- Point reads by `_id` through the Python API: within 2× of raw LMDB through its Python binding.
- Durable inserts (`fsync` on commit, 16 concurrent writers): higher throughput than SQLite with `synchronous=FULL` in WAL mode.
- Indexed queries and scans: clearly faster than SQLite JSON queries with expression indexes.
- Over 100× faster than TinyDB on every workload, with full durability, which TinyDB does not offer.

---

## 10. Challenges and solutions

The problems this project will hit, and how to solve each one.

### 10.1 Performance

| Challenge | Why it happens | Solution |
|---|---|---|
| Python is too slow for a storage engine | Interpreter overhead on byte-level work | Rust core (PyO3); Python only orchestrates (section 8.1) |
| The GIL blocks parallelism | CPython runs one thread of Python code at a time | Release the GIL for real engine work, not for microsecond reads; support free-threaded CPython; server mode for many processes |
| Per-record Python–Rust overhead | Each crossing costs about a microsecond | Batch APIs, batched cursors, filtering in Rust |
| Building Python dicts is expensive | Every record turns into many Python objects | Lazy decoding, projection pushdown, `raw=True` record views |
| `fsync` caps write throughput | One flush per commit takes 0.1–10 ms | Group commit (`durability="group"`, the default); `durability="relaxed"` where losing the last ~100 ms to a power loss is acceptable |
| Full scans evict hot data | LRU caches are not scan-resistant | CLOCK-Pro or S3-FIFO eviction; scans bypass the hot set |
| Hot records under heavy contention | Many writers update the same record | Internal retry for single-record operators; advise sharding counters into N sub-records |
| Deep pagination is slow | `skip(n)` reads n records first | Keyset pagination with `after=` tokens |
| Space and write amplification | MVCC versions, tombstones, page rewrites | Background vacuum, LZ4, free-list reuse, online compaction |

### 10.2 Durability and correctness

| Challenge | Why it happens | Solution |
|---|---|---|
| Crash in the middle of a write | The process or power dies during I/O | Redo-only WAL; atomic batches; recovery on open |
| Torn pages | Pages are larger than what the disk writes atomically | Full page image in the WAL on the first change after a checkpoint; checksums on every page |
| `fsync` failures | The kernel may drop dirty pages after a failed `fsync` | Treat it as fatal: stop writes, restart, recover from the WAL |
| Disks that do not really flush | Volatile drive write caches | `FlushFileBuffers`, which also asks the drive to flush its cache; document power-loss-protected SSDs; `senorita doctor` warns |
| New files vanish after a power cut | The directory entry was never flushed | NTFS journals directory changes: sync a file after creating, renaming or deleting files (the WAL syncs each new segment), and use write-through renames |
| Silent corruption (bit rot) | Media errors, firmware bugs | Checksums verified on every read, background scrubbing, `CorruptionError` (never silently ignored), backups |
| An index disagrees with its data | Separate, non-atomic writes | Index entries share the record's write set and WAL record; `senorita check` verifies |
| Two concurrent inserts break a unique index | Check-then-insert race | Uniqueness validated inside the commit sequencer |
| On-disk format changes break old data | New features need new layouts | Version byte in every structure, a written compatibility policy, `senorita upgrade` with an automatic backup, golden-file tests |
| Disk full | Writes fail at random points | Preallocated WAL, reserved space, switch to read-only cleanly with an alert |
| Clock jumps (NTP, VMs) | Wall-clock time goes backwards | Monotonic commit timestamps from a counter; UUIDv7 generation with a monotonic sequence; hybrid logical clocks for replication |

### 10.3 Concurrency and async

| Challenge | Why it happens | Solution |
|---|---|---|
| Deadlocks | Transactions wait on each other in a cycle | OCC (no record locks); metadata locks in a fixed order, with timeouts |
| Write conflicts annoy users | Optimistic transactions abort when they collide | Automatic retry for single-record operations; `run_transaction()` with backoff for multi-record transactions |
| Write skew under snapshot isolation | Two transactions each read what the other writes | Offer `serializable` (read-set validation); document the anomaly |
| Long transactions bloat storage | An old snapshot pins old versions | `max_txn_duration`, `cursor_idle_timeout`, an oldest-snapshot metric, warnings |
| Async code blocks the event loop | Disk I/O or CPU work on the loop thread | Thread pool or Rust runtime; CI runs async tests in asyncio debug mode |
| Cancellation leaves an unknown state | A task is cancelled during commit | Roll back before commit, shield during commit; `CommitOutcomeUnknown` plus idempotency keys |
| Several processes open the same files | Scripts, workers and notebooks all open `./data` | OS file lock with a clear `ClusterLockedError`; server mode for several writers; read-only opens |
| Concurrency bugs are hard to reproduce | Thread interleavings vary from run to run | Deterministic simulation testing, `loom` for Rust primitives, ThreadSanitizer, stress tests (section 11) |

### 10.4 Platform and packaging

| Challenge | Why it happens | Solution |
|---|---|---|
| Windows file semantics | Open files cannot be renamed or deleted by default; mmap cannot grow a mapped file | Open with `FILE_SHARE_DELETE`; explicit I/O instead of mmap; remap only for read-only views |
| Antivirus slowdowns and locks | Real-time scanners lock database files on Windows | Document exclusions; retry sharing violations with backoff; `senorita doctor` detects the problem |
| Cloud-sync folders corrupt live databases | OneDrive, Dropbox and iCloud sync half-written files and take locks | Detect known sync folders and warn (or refuse with `strict_paths=True`); use `backup()` to copy into synced folders |
| Network file systems | NFS and SMB locks and `fsync` behave unreliably | Refuse or warn on network paths; use server mode instead |
| Long paths on Windows | The 260-character `MAX_PATH` limit | Use `\\?\` long-path prefixes internally |
| Shipping a native extension | Two CPUs (x86-64, arm64), regular and free-threaded CPython | `maturin`, PGO builds on each processor, version-specific wheels with and without the GIL, and the pure-Python fallback engine |
| Python versions keep moving | New CPython every year | Support only the latest CPython and newer (3.15+ at the time of writing; see [Supported platforms](#supported-platforms)); raise the minimum when a new version ships; test pre-releases in CI |

### 10.5 Security

| Challenge | Why it happens | Solution |
|---|---|---|
| RBAC can be bypassed in embedded mode | Code in the same process can read the files directly | Be explicit about it; OS permissions, encryption at rest, server mode for real isolation |
| NoSQL operator injection | User input arrives as a dict such as `{"$ne": ""}` | Strict values by default, `F`, `trusted()` and `literal()`, typed models; never accept a whole filter from outside |
| Brute-force logins | Password guessing over the network | Argon2id, backoff and lockout, rate limits, audit alerts |
| Nonce reuse destroys AES-GCM | Pages are rewritten very often, and a restored folder would restore a counter | Random 192-bit nonces: the XAES-256-GCM construction, or XChaCha20-Poly1305 |
| Page swap or replay attacks | An attacker moves encrypted pages around, or puts old ones back | Cluster, key number and location as associated data; detecting old ones needs a trusted counter outside the folder (Later) |
| Key loss means data loss | Users lose passphrases, machines and accounts | A recovery key, a warning until there is one, two copies of the key file, and new keys without re-encrypting data |
| Secrets linger in Python memory | `str` is immutable and cannot be wiped | Keys only in Rust (`zeroize`, locked memory); a function can supply the passphrase when it is needed |
| "Right to be forgotten" | Deleted data lingers in old versions, the WAL and backups | Vacuum plus WAL recycling; crypto-shredding with per-database or per-collection keys |
| IP filter bypass | IPv4-mapped IPv6 addresses, spoofed proxy headers | Normalise addresses; PROXY protocol only from trusted proxies |
| ReDoS and other query-based denial of service | Malicious regexes and huge `$in` lists | Linear-time regex engine, limits on query size and time |
| Supply-chain attacks | Compromised dependencies or build pipeline | Minimal dependencies, audits, Trusted Publishing, attestations, SBOM |

---

## 11. Testing strategy

A database earns trust through its tests. This is where the "resilient" goal is actually achieved.

| Layer | What | Tools |
|---|---|---|
| Unit tests | Every module, both languages | `pytest`, `cargo test` |
| Model-based tests | Random sequences of CRUD and transaction operations run against Senorita **and** a plain in-memory dict model; results must match exactly | Hypothesis `RuleBasedStateMachine` |
| Differential tests | The Rust engine against the pure-Python reference engine, operation by operation. Optionally, query semantics against MongoDB for the compatible operator subset | Hypothesis, CI service containers |
| Crash tests | Run a workload in a subprocess and kill it (`SIGKILL` or `TerminateProcess`) at random moments and at named failpoints (before or after a WAL append, during `fsync`, mid-checkpoint). Reopen and check the invariants below | Custom harness, `fail` crate for failpoints |
| Power-loss simulation | A test VFS keeps unsynced writes in memory and drops or tears them when a "power cut" is simulated. Also run on LazyFS, a FUSE file system that loses unsynced data | Fault-injecting VFS, LazyFS |
| Fault injection | `ENOSPC`, `EIO` on read, write and `fsync`, slow disks, random bit flips. Senorita must detect each one and degrade gracefully | Fault-injecting VFS |
| Deterministic simulation | Concurrency and, later, replication run under a seeded scheduler with a simulated clock, disk and network. Any failure replays from its seed | Simulation harness (the FoundationDB and TigerBeetle approach) |
| Concurrency checks | Explore interleavings of lock-free structures; detect data races and undefined behaviour | `loom`, ThreadSanitizer, Miri, a free-threaded CPython CI job |
| Fuzzing | Record decoder, key decoder, query parser, wire protocol, WAL and page readers | `cargo-fuzz` (libFuzzer), Atheris; OSS-Fuzz once public |
| Security tests | An RBAC matrix (every role × action × resource, with the expected allow or deny); "every public method declares its action"; IP-list edge cases (IPv4-mapped IPv6, overlapping CIDRs); injection; TLS configuration | `pytest` (parametrised) |
| Compatibility tests | Open clusters created by every earlier release (golden files in the repository) and back up or restore across versions | `pytest` |
| Performance tests | Benchmarks with regression thresholds | `criterion`, `pytest-benchmark` or `asv` |
| Mutation testing | Prove that the tests actually catch bugs in critical modules (WAL, recovery, MVCC, RBAC) | `cargo-mutants`, `mutmut` |
| Soak tests | 24-hour mixed workloads with periodic crashes, checking memory, file growth and latency drift | Nightly CI job |

**Invariants checked after every crash or fault:**

1. Every acknowledged commit is present.
2. No partial transaction is visible.
3. Every index matches its collection exactly.
4. Every checksum is valid, or the damage is reported as corruption (never silently ignored).
5. The catalog is consistent, and the audit chain verifies.

**CI matrix:** Windows × the latest CPython and its free-threaded build × x86-64 and arm64. Coverage target: at least 90% of lines in the core, plus mutation-score goals for critical modules.

---

## 12. Project structure

```
senorita/
|-- pyproject.toml                  # maturin build backend, metadata, extras: [server], [otel], [kms]
|-- Cargo.toml                      # Rust workspace
|-- readme.md
|-- SECURITY.md                     # vulnerability disclosure policy
|-- CHANGELOG.md
|-- LICENSE
|-- crates/
|   |-- senorita-python/            # PyO3 bindings only: builds the senorita._core extension
|   `-- senorita-core/              # Rust engine, no Python dependency (cargo test runs anywhere)
|       `-- src/
|           |-- checksum.rs         # CRC32C for pages and WAL records
|           |-- vfs/                # OS file layer, fault-injecting VFS, in-memory VFS
|           |-- pager/              # pages, buffer pool, free list
|           |-- btree/              # B+tree, overflow pages, bulk loader
|           |-- wal/                # segments, group commit, checkpoints, recovery
|           |-- mvcc/               # timestamps, snapshots, OCC validation, vacuum
|           |-- codec/              # record format, memcomparable key encoding
|           |-- exec/               # scan, filter, sort, top-K, aggregation operators
|           |-- crypto/             # AEAD page encryption, key wrapping, zeroize
|           |-- compress/           # LZ4, Zstd
|           `-- server/             # (v1.0) tokio server, TLS, protocol, IP access list
|-- python/
|   `-- senorita/
|       |-- __init__.py             # open, open_async, connect, F, ASC, DESC, errors
|       |-- py.typed
|       |-- client/                 # Cluster, Database, Collection, Cursor (sync + async)
|       |-- txn/                    # Transaction, run_transaction, retry policy
|       |-- query/                  # parser, AST, normaliser, planner, expression builder (F)
|       |-- storage/                # StorageEngine protocol, native, memory and reference engines
|       |-- security/               # auth, rbac, ip_access, audit, key providers, limits
|       |-- server/                 # MVP asyncio server, protocol, rate limiting
|       |-- backup/                 # backup, restore, PITR, import and export
|       |-- odm/                    # typed models (Pydantic, msgspec, dataclasses)
|       |-- migrations/             # versioned migrations
|       |-- observability/          # metrics, logging, tracing, slow-query log
|       |-- cli/                    # `senorita` command and shell
|       |-- config.py               # code, senorita.toml and environment layering
|       `-- errors.py               # exception hierarchy
|-- tests/
|   |-- unit/  property/  differential/  crash/  fault/  security/
|   |-- compat/                     # golden files from earlier releases
|   `-- fuzz/
|-- benchmarks/                     # YCSB-style suite and competitor adapters
`-- docs/
    |-- adr/                        # architecture decision records (one per major decision)
    |-- format.md                   # on-disk format specification
    |-- protocol.md                 # wire-protocol specification
    `-- guides/                     # tutorials, operations, security hardening
```

---

## 13. Roadmap

Each milestone ends with exit criteria that are proven by tests, not by opinion.

On 2026-12-14 the order after M3 changed to put the embedded library first: security, reliability and speed for applications that open their own database come before v1.0. Server mode, users and roles, the audit log and the CLI moved to M8+.

| Milestone | Deliverables | Exit criteria |
|---|---|---|
| **M0: Foundations** | Repository, `pyproject.toml` with maturin, CI matrix, lint and type checks (`ruff`, `mypy --strict`, `clippy`, `rustfmt`), error hierarchy, config, `StorageEngine` protocol, memory engine, codec v1, the `Cluster`, `Database`, `Collection` and record API on the memory engine | CRUD passes the Hypothesis model tests on Windows |
| **M1: Durable embedded engine** | VFS, pager, buffer pool, B+tree, redo WAL, group commit, checkpoints, recovery, checksums, file lock, format versioning (or the LMDB fast track from section 8.1) | 10,000 random-kill crash tests with zero lost acknowledged commits; fault-injection suite green |
| **M2: Queries and indexes** | Filter and update operators, projection, sort, limit, keyset cursors, secondary, compound and unique indexes, rule-based planner, `explain()`, core aggregation stages, NDJSON import and export | Query-semantics suite (and optional MongoDB differential tests) green; first benchmark baseline published |
| **M3: Transactions, MVCC, async** | Snapshot isolation, OCC, commit sequencer, vacuum, metadata locks, `run_transaction`, the full async API, cancellation safety, backpressure | Concurrent model tests and stress tests show no anomalies; async suite clean in asyncio debug mode |
| **M4: Security for embedded apps** | Operator-injection protection; encryption at rest (pages and WAL) with envelope keys from the Windows keyring, a passphrase or an environment variable, and key rotation; resource limits; secret redaction in logs and errors | Injection test suite green; crash, recovery and model tests pass with encryption on; no stored or queried value appears in an error message. Design: [docs/design/m4-security.md](docs/design/m4-security.md) |
| **M5: Reliability and operations** | Online and incremental backup with verification, restore, point-in-time recovery, `check`, `repair` and `salvage`, compaction, TTL collections, read-only degradation on disk full or corruption, background scrubbing, migrations, observability (metrics, structured and slow-query logs) and deployment checks (`doctor`), all as Python APIs. Backups of an encrypted cluster are encrypted | Automated restore drills in CI; repair and salvage recover data in damaged-file tests; soak test passes. Design: [docs/design/m5-reliability.md](docs/design/m5-reliability.md) |
| **M6: Speed** | Per-record work in Rust (decoding, filters, projection), fast paths for `_id` reads and other simple operations, cached and cost-based query plans, smaller WAL records (changed bytes instead of whole pages), the async API's faster path without a thread hop per operation (section 8.8), allocator and PGO builds | The section 9.4 targets met; benchmarks against SQLite and MongoDB at equal durability published (after v1.0, decided 2026-12-15). Design: [docs/design/m6-speed.md](docs/design/m6-speed.md), whose section 6 lists what is left |
| **M7: v1.0** | Complete docs, including a FastAPI integration guide; API and file-format freeze with an upgrade path; semantic versioning and a long-term-support policy; signed Windows wheels; a long fuzzing run over every parser of untrusted bytes, once the formats are final; then a full review and new benchmarks, the cost of encryption included | Every "industry-ready" box in section 1 is checked; fuzzing clean for the agreed time |
| **M8+: Later** | Server mode (wire protocol, TLS 1.3, sessions, IP access list, rate limits, a connection-pooling client, `/metrics`, `/health` and `/ready`), users (Argon2id) and roles (RBAC), the audit log, and the `senorita` CLI and shell; then the LSM engine, `serializable` isolation, ODM extras, full-text search, vector search, change streams, replication and Raft failover, record-level security, client-side field encryption, and drivers for other languages | Each feature ships with its own design record (ADR) and test plan; server mode also needs protocol fuzzing, a load test that reaches the targets and a completed hardening checklist |

---

## 14. Configuration reference

Precedence (highest first): **arguments in code → environment variables (`SENORITA_<SECTION>__<KEY>`) → `senorita.toml` → defaults**.

```toml
# senorita.toml: all values shown are the defaults unless noted

[storage]
engine = "auto"                  # "auto" (memory without a path, btree with one) | "memory" | "btree" | "lsm" (Later)
page_size = "16KiB"              # fixed when the cluster is created
cache_size = "64MiB"             # also the most one write batch can touch
min_free_space = "256MiB"        # with less left on the disk, the cluster is read-only until there is room
scrub_interval = "7d"            # read every page from the disk once in this time; inf turns it off
compression = "lz4"              # "none" | "lz4" | "zstd"

[durability]
mode = "group"                   # "group" | "relaxed"
sync_interval = "100ms"          # relaxed mode: how often the log is synced
wal_segment_size = "64MiB"
checkpoint_interval = "5m"       # if something was written; inf: only by size
checkpoint_wal_size = "1GiB"     # also checkpoint when this much WAL has accumulated

[backup]
# wal_archive = "E:/archive"     # unset by default; a copy of the log, for restoring to any moment

[transactions]
isolation = "snapshot"           # "snapshot" | "serializable" (Later)
max_txn_duration = "60s"
max_write_set = "64MiB"
lock_timeout = "5s"

[limits]
max_record_size = "16MiB"
max_nesting_depth = 100
cursor_idle_timeout = "10m"      # a cursor unread this long expires
query_timeout = "30s"            # time one operation may run; inf turns it off
sort_memory_limit = "100MiB"     # held by one sort, $group, distinct or $lookup result
max_in_values = 100000           # values in one $in, $nin or $all
max_regex_length = 4096          # bytes
max_concurrent_ops = 1024

[data]
naive_datetime = "reject"        # "reject" | "utc": how datetimes without a timezone are treated

[security]
auth = true                      # always on in server mode
strict_values = true             # refuse operators in plain dicts; code uses F or trusted()
encryption = "auto"              # "none" | "auto" (on when a key provider is set) | "aes-256-gcm" | "xchacha20-poly1305"
# key_provider = "keyring"       # unset by default; "keyring" | "env" (SENORITA_MASTER_KEY). A passphrase is given in code
password_hash = "argon2id"

[audit]
enabled = true
fail_closed = false
events = ["auth", "ddl", "rbac", "config", "backup"]

[server]
bind = ["127.0.0.1:7707"]
local_socket = true              # a named pipe
tls_cert = "certs/server.pem"    # example path; there is no default certificate
tls_key = "certs/server.key"     # example path
tls_min_version = "1.3"
max_connections = 1000
max_message_size = "48MiB"
idle_timeout = "10m"

[server.ip_access]
allow = ["127.0.0.1/32", "::1/128"]
deny = []
trusted_proxies = []

[observability]
slow_query_threshold = "100ms"   # log operations that take this long; inf: none
redact_literals = true           # without the values of their filters
metrics_bind = "127.0.0.1:9707"  # server mode
log_format = "json"              # server mode; a library leaves that to the application
```

---

## 15. Error model

Every exception carries a stable numeric `.code` (identical over the wire) and a `.retryable` flag. Names avoid Python's built-in `ConnectionError` and `TimeoutError` so they never shadow them.

```
SenoritaError
|-- ConfigurationError
|   `-- EncryptionKeyError                  the key is wrong or missing; the files may be fine
|-- InvalidOperation                        closed cluster, cursor changed after iteration started
|-- NetworkError
|   |-- OperationTimeout                   retryable
|   `-- CommitOutcomeUnknown               retry only with an idempotency key
|-- AuthenticationError
|-- PermissionDenied                        RBAC or IP access list
|-- NotFound
|   |-- DatabaseNotFound
|   `-- CollectionNotFound
|-- AlreadyExistsError                      explicit create or rename onto a taken name
|-- ValidationError                         bad query, bad update, validator failure
|-- DuplicateKeyError                       unique index violation
|-- TransactionError
|   |-- WriteConflict                       retryable
|   |-- TransactionTooLarge
|   `-- TransactionExpired
|-- ResourceLimitExceeded                   quotas, size, depth, query time, Overloaded
|-- ClusterLockedError                      another process owns the cluster
|-- ReadOnlyError                           disk full, damage or a failed sync: see cluster.health()
`-- StorageError
    |-- DiskFullError
    |-- CorruptionError                     never silently ignored
    `-- IncompatibleFormatError             written by an older format, or a newer unknown one
```

---

## 16. Contributing, security policy and license

**Contributing**

- **Style:** `ruff` and `mypy --strict` for Python; `rustfmt` and `clippy -D warnings` for Rust. Every public API has type hints and docstrings.
- **Design records:** any change to the on-disk format, the wire protocol, security behaviour or a public API needs an ADR in `docs/adr/` before code. Format changes also need a compatibility test.
- **Tests are required:** a bug fix comes with a test that fails without the fix. Changes to storage or transactions must pass the crash and fault suites.
- **Unsafe Rust** is allowed only in small, documented modules that Miri and the fuzzers cover.

**Security policy**

**No independent review:** Senorita has not been reviewed by outside security experts. Its security features are described and tested openly, but you decide, at your own discretion, whether they are enough for your data.

Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md), never in a public issue. Before v1.0 the policy also needs acknowledgement and fix-time targets, a supported-versions table and coordinated disclosure through CVEs.

**License**

To be decided before the first public release. **Apache-2.0** is recommended: it is permissive and includes an explicit patent grant, which matters for database technology. MIT is the simpler alternative.
