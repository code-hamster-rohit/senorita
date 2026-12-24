# Senorita

A NoSQL database that runs inside your Python application. It keeps records that look like dicts in a folder on the disk, with the queries, indexes and transactions of a database, and without a server to install.

```python
import senorita
from senorita import F

with senorita.open_cluster() as cluster:
    products = cluster["shop"]["products"]
    products.insert_one({"name": "Desk lamp", "price": 35, "tags": ["office", "light"]})
    print(products.find_one((F.price < 100) & (F.tags == "office"))["name"])  # Desk lamp
```

It needs Windows and Python 3.15 or later. Those who know pymongo will find [most names unchanged](docs/api.md#coming-from-pymongo).

- [What it has](#what-it-has) · [What it is not for](#what-it-is-not-for) · [Installing](#installing) · [Quick start](#quick-start) · [Limits](#limits)
- [Guides](#guides) · [Configuration](#configuration) · [Errors](#errors) · [Supported platforms](#supported-platforms)
- [What comes later](#what-comes-later) · [Working on Senorita](#working-on-senorita) · [Security and license](#security-and-license)

## What it has

- **Queries** like those of MongoDB, as Python expressions or as dicts: filters, updates, projections, sorting, pages and aggregation.
- **Indexes** on one field or several, unique ones, on the elements of arrays, and ones that let records expire. `explain()` shows what a query used.
- **Transactions** over any records of any collections. Each sees the data as it was when it began, and readers and writers never wait for each other.
- **Durability.** When a write returns, it is on the disk. After a crash or a power cut, the cluster opens with every commit that had returned. Checksums find damage, and damaged data is never returned as if it were good.
- **Encryption** of everything on the disk, with a key from the Windows account, a passphrase or a secret store.
- **Backups** while it is in use, full or incremental, and a restore to any moment. Checks, repair, and salvage for the worst case.
- **asyncio.** The whole API also as coroutines, which never hold up the event loop.
- **What operation needs:** health, metrics, a log of slow queries, migrations, and `doctor()`, which looks at how it is deployed.
- **Types.** Records hold text, integers of any size, floats, `Decimal`, booleans, `None`, bytes, `datetime`, `date`, `UUID`, lists and dicts. The package has full type hints, and no dependencies.

## What it is not for

- **Several processes or machines.** One process has a cluster open, and a second one gets an error. A web application runs with one worker process, whose threads and tasks share the cluster.
- **Shared or synced folders:** a network drive, OneDrive, Dropbox and the like. The data belongs on a disk of the computer.
- **Large analyses.** It is made for many small reads and writes. Export the data for reports over all of it.
- **SQL.**

## Installing

Senorita is not on PyPI. Each [release](https://github.com/code-hamster-rohit/senorita/releases) has a wheel for every supported Python and processor. Download the one for yours and install the file:

```
pip install senorita-1.0.0-cp315-cp315-win_amd64.whl
```

[releases.md](docs/releases.md) says which one that is, and how to check that it is genuine.

## Quick start

A cluster is a folder. It has databases, which have collections, which have records. Nothing but the cluster has to be created first:

```python
import senorita
from senorita import F

cluster = senorita.open_cluster("data", create=True, encryption="none")
products = cluster["shop"]["products"]

products.insert_many(
    [
        {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office", "steel"]},
        {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
        {"name": "Mug", "price": 7.5, "stock": 0, "tags": []},
    ]
)
for product in products.find((F.price < 100) & (F.stock > 0)):
    print(product["name"])  # Desk lamp

products.create_index("price")
products.update_one({"name": "Mug"}, {"$inc": {"stock": 20}, "$set": {"price": 8}})
print(products.find_one({"name": "Mug"}, ["price", "stock", "tags"])["stock"])  # 20
print(products.count(F.tags == "office"))  # 2
```

(`encryption="none"` says that this cluster need not be encrypted. Without a word on it, a new one warns you. The [security guide](docs/security.md#turning-it-on) shows how to encrypt it.)

What belongs together goes into a transaction. Here, no chair is sold twice, and none leaves the stock without an order:

```python
def sell(txn, name, pieces):
    shop = txn["shop"]
    product = shop["products"].find_one_and_update(
        (F.name == name) & (F.stock >= pieces), {"$inc": {"stock": -pieces}}
    )
    if product is None:
        raise ValueError("there are not so many")
    shop["orders"].insert_one({"product": product["_id"], "pieces": pieces})


cluster.run_transaction(sell, "Office chair", 2)
print(products.find_one({"name": "Office chair"})["stock"])  # 1
cluster.close()
```

`run_transaction()` commits at the end. If something raises, nothing of it happens, and if somebody else changed the same record first, it runs again.

With `asyncio`, the names are the same:

```python
import asyncio


async def dearest():
    async with senorita.open_async("data") as cluster:
        async for product in cluster["shop"]["products"].find(sort=-F.price, limit=1):
            print(product["name"])  # Office chair


asyncio.run(dearest())
```

`senorita.open_cluster()` without a folder keeps everything in memory, which is handy for tests.

## Limits

| | At most | Setting |
|---|---|---|
| A record | 16 MiB, and 100 dicts and lists in each other | `max_record_size`, `max_nesting_depth` |
| A transaction | 64 MiB of changes, on as many pages as fit into the cache, within a minute | `max_write_set`, `cache_size`, `max_txn_duration` |
| A query | 30 seconds, and 100 MiB held by a sort or a group | `query_timeout`, `sort_memory_limit` |
| A cursor | 10 minutes between two reads | `cursor_idle_timeout` |

What goes beyond a limit raises an error that names it. The [queries guide](docs/queries.md#what-is-not-there) lists the operators of MongoDB that Senorita does not have.

## Guides

| | |
|---|---|
| [Queries](docs/queries.md) | What filters, updates, sorts and pipelines can hold, and what an index can serve |
| [API reference](docs/api.md) | Every class, method, setting and error, and what is called differently in pymongo |
| [FastAPI](docs/fastapi.md) | A web application, from the first endpoint to the Windows service, with an [example](examples/fastapi/readme.md) |
| [Security](docs/security.md) | Input from users, encryption, keys, and what Senorita does not protect from |
| [Operations](docs/operations.md) | Backups, restoring, monitoring, and what to do when something is wrong |
| [Releases](docs/releases.md) and [upgrading](docs/upgrading.md) | Getting a release, checking it, and going from one to the next |
| [Versioning](docs/versioning.md) and [changelog](CHANGELOG.md) | What may change in which release, and what has changed |
| [Benchmarks](docs/benchmarks.md) | How fast it is, and how that was measured |
| [File format](docs/format.md) | Every byte on the disk |

## Configuration

A setting is an argument of `senorita.open_cluster()`, an environment variable such as `SENORITA_STORAGE__CACHE_SIZE`, or a line in `senorita.toml` in the cluster's folder. The first of these that has it wins. These are all there are, with their defaults:

```toml
[storage]
engine = "auto"                  # "btree" on the disk, "memory" without a folder
page_size = "16KiB"              # fixed when the cluster is created
cache_size = "64MiB"
min_free_space = "256MiB"        # with less left on the disk, the cluster is read-only
scrub_interval = "7d"            # reads every page once in this time, to find damage early

[durability]
mode = "group"                   # "relaxed": commits do not wait for the disk
sync_interval = "100ms"          # for "relaxed": what a power cut can take with it
checkpoint_interval = "5m"
checkpoint_wal_size = "1GiB"
wal_segment_size = "64MiB"

[backup]
# folder = "E:/backups"          # backups are made there while the database is open
every = "1d"
# keep = "30d"                   # without it: 7 days, 4 weeks and 12 months, one of each
# wal_archive = "E:/archive"     # a copy of the log, to restore any moment

[transactions]
max_txn_duration = "1m"
max_write_set = "64MiB"

[limits]
max_record_size = "16MiB"
max_nesting_depth = 100
query_timeout = "30s"
sort_memory_limit = "100MiB"
cursor_idle_timeout = "10m"
max_in_values = 100000
max_regex_length = 4096
max_concurrent_ops = 1024

[data]
naive_datetime = "reject"        # "utc": take one without a time zone as UTC

[security]
strict_values = true             # refuses operators in a dict that is not trusted()
encryption = "auto"              # or "none", "aes-256-gcm", "xchacha20-poly1305"
# key_provider = "keyring"       # better set in code: see the security guide

[observability]
slow_query_threshold = "100ms"
redact_literals = true           # the log shows no values of slow queries
```

The [API reference](docs/api.md#settings) explains each. In Python, `mode` is called `durability`.

## Errors

Every error is a `SenoritaError`, with a number that never changes in `code`, and in `retryable` whether it can help to try again. Messages never show what a record holds.

```
SenoritaError
|-- ConfigurationError              a setting or an argument cannot be used
|   `-- EncryptionKeyError          the key does not open the cluster, or there is none
|-- InvalidOperation                the cluster is closed, the transaction is over...
|-- NetworkError                    (kept for a server mode, like the next four)
|   |-- OperationTimeout
|   `-- CommitOutcomeUnknown
|-- AuthenticationError
|-- PermissionDenied
|-- NotFound                        an index with this name, for example
|   |-- DatabaseNotFound
|   `-- CollectionNotFound
|-- AlreadyExistsError              the name is taken
|-- ValidationError                 the filter, the update or the record is not valid
|-- DuplicateKeyError               another record has this value of a unique index
|-- TransactionError
|   |-- WriteConflict               another transaction was first; try again
|   |-- TransactionTooLarge
|   `-- TransactionExpired
|-- ResourceLimitExceeded           a query took too long, a record is too big...
|-- ClusterLockedError              another process has the cluster open
|-- ReadOnlyError                   nothing can be written: see cluster.health()
`-- StorageError
    |-- DiskFullError
    |-- CorruptionError             something stored is damaged
    `-- IncompatibleFormatError     a newer version wrote the files, or one before 1.0
```

## Supported platforms

| | Supported | Tested in CI |
|---|---|---|
| Operating system | Windows 10 and later | `windows-latest` and `windows-11-arm` |
| Processor | x86-64 and arm64 | both: every test runs on each |
| Python | CPython 3.15 and later, including the free-threaded build | 3.15 and 3.15t |
| Rust (to build from source) | 1.100 and later | latest stable |

## What comes later

In releases of 1.x, as they are needed: compression, `bulk_write`, partial indexes, validation of records, and CSV, among others. A server for several processes and machines, with users and roles, comes after that. The [plan](docs/design/plan.md#13-roadmap) has the whole list, and no dates.

## Working on Senorita

### Development setup

It takes Windows, Python 3.15 or later, Rust 1.100 or later ([rustup](https://rustup.rs)), and the Visual Studio Build Tools with the C++ workload. Keep the repository, or at least its `target` folder, out of folders that a cloud service syncs.

```
python -m venv .venv
.venv\Scripts\activate
pip install -e ".[dev]"
pytest
ruff check . && ruff format --check . && mypy
cargo test -p senorita-core
```

`pip install` compiles the engine, and has to run again after a change of the Rust code. `HYPOTHESIS_PROFILE=ci` tests every property with 500 examples, and `SENORITA_TEST_SEEDS=200` makes the crash tests of the engine longer. `python benchmarks/pgo.py` builds a wheel like those of the releases (it needs `rustup component add llvm-tools`).

### What is where

| | |
|---|---|
| `python/senorita` | The package: the API, queries and the planner |
| `crates/senorita-core` | The storage engine, in Rust: files, log, B+tree, encryption, recovery |
| `crates/senorita-python` | What connects the two |
| `tests` | The tests of the package. Those of the engine are next to its code |
| `fuzz` | The [fuzzing](fuzz/README.md) of everything that reads bytes |
| `examples/fastapi` | The example of the FastAPI guide |
| `docs/design` | Why it is as it is: the [plan](docs/design/plan.md), and a document for each milestone |

### Rules

- **Design first.** A change of the file format, of what security promises or of the public API is written down in `docs/design` before its code. A new format also needs a test with files of the old one ([versioning](docs/versioning.md)).
- **Tests.** A fix comes with a test that fails without it.
- **Style.** `ruff` and `mypy --strict` for Python, `rustfmt` and `clippy` without warnings for Rust. Unsafe Rust is denied, except in the few places that allow it and say why.
- **Documents.** Public names have type hints and a docstring. The API reference is made from them: `python docs/build_api.py`. The tests run the examples in the guides.

## Security and license

Please report vulnerabilities in private, as [SECURITY.md](SECURITY.md) says. No outside expert has reviewed Senorita so far. The [security guide](docs/security.md) says what it protects and what not, so that you can decide whether that is enough for your data.

Senorita is licensed under the [Apache License 2.0](LICENSE).
