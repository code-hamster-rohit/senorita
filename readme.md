# Senorita

A NoSQL database that runs inside your Python program. It keeps records that look like dicts in a folder on the disk, with the queries, indexes and transactions of a database, and without a server to install.

```python
from senorita import db

db.products.add(name="Desk lamp", price=35, tags=["office", "light"])

for product in db.products.where(t"price < 100 and 'office' in tags"):
    print(product.name)  # Desk lamp
```

It needs Windows and Python 3.15 or later. New to databases? The [first steps](docs/first-steps.md) begin at the very beginning. Coming from pymongo? You will find most names unchanged, and [a page](docs/from-pymongo.md) with both side by side.

- [What it has](#what-it-has) · [What it is not for](#what-it-is-not-for) · [Installing](#installing) · [Quick start](#quick-start) · [Limits](#limits)
- [Guides](#guides) · [Configuration](#configuration) · [Errors](#errors) · [Supported platforms](#supported-platforms)
- [What comes later](#what-comes-later) · [Working on Senorita](#working-on-senorita) · [Security and license](#security-and-license)

## What it has

- **Five words** for nearly everything: `add`, `get`, `where`, `update` and `delete`. Conditions and changes are written in Python, and what a user typed can never become a part of them.
- **Your own logic,** in functions with one line above them. What such a function changes is stored as a whole or not at all, and it runs again if somebody else was faster.
- **A setup file** that says where the records are and what they need, so that the code holds only logic.
- **The language of MongoDB,** too: filters and updates as dicts, projections, pages and aggregation.
- **Indexes** on one field or several, unique ones, on the elements of arrays, and ones that let records expire. If one is missing, the log and `doctor()` name the line that adds it.
- **Transactions** over any records of any collections. Each sees the data as it was when it began, and readers and writers never wait for each other.
- **Durability.** When a write returns, it is on the disk. After a crash or a power cut, the cluster opens with every commit that had returned. Checksums find damage, and damaged data is never returned as if it were good.
- **Speed.** The engine is written in Rust, and filters, sorts and groups run in it. In a second, it reads 99,000 records by key on a laptop, and 16 threads store 10,200, each of them safe on the disk. That is more than SQLite and MongoDB do there. The [benchmarks](docs/benchmarks.md) say how it was measured, and where others are faster.
- **Encryption** of everything on the disk, with a key from the Windows account, a passphrase or a secret store.
- **Backups** while it is in use, by themselves if you name a folder, full or incremental, and a restore to any moment. Checks, repair, and salvage for the worst case.
- **asyncio.** The whole API also as coroutines, which never hold up the event loop.
- **What operation needs:** health, metrics, a log of slow queries, migrations, and `doctor()`, which looks at how it is deployed.
- **Types.** Records hold text, integers of any size, floats, `Decimal`, booleans, `None`, bytes, `datetime`, `date`, `UUID`, lists and dicts. Small pictures and sounds can go into a record as bytes, up to 16 MiB. Big files belong in a folder, with their path in the record. The package has full type hints, and no dependencies.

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

`python -m senorita init` writes a setup file, `senorita.toml`, into the folder of your program. This one is for a small shop:

```toml
[database]
folder = "data"

[collections.products]
key = "name"                   # what get() finds a record by
index = ["price", "tags"]      # searching and sorting by these is fast

[backup]
folder = "E:/backups"          # one a day, while the program runs

[security]
encryption = "none"            # or key_provider = "keyring": only opens for this Windows account
```

Nothing has to be created, opened or closed:

```python
from senorita import db

db.products.add(name="Desk lamp", price=35, stock=12, tags=["office", "light"])
db.products.add([
    {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office", "steel"]},
    {"name": "Mug", "price": 7.5, "stock": 0},
])
print(db.products.get("Desk lamp").price)  # 35

limit = 100
for product in db.products.where(t"price < {limit} and stock > 0").sort("-price"):
    print(product.name)  # Desk lamp

db.products.where(name="Mug").update(price=8, stock=20)
print(db.products.where(t"'office' in tags").update(t"price *= 0.9"))  # 2
print(db.products.where(t"stock == 0").count())  # 0
```

A name in a condition is a field, and a value from the program stands in braces. `show()` in place of `count()` prints the records as a table.

What needs logic of its own goes into a function. Here, no chair is sold twice, and none leaves the stock without an order:

```python
@db.products.update
def sell(product, pieces, customer):
    if product.stock < pieces:
        raise ValueError("there are not so many")
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces, customer=customer)


@db.products.rule
def price_must_be_positive(product):
    return product.price > 0


sell("Office chair", 2, "Asha")
print(db.products.get("Office chair").stock)  # 1
print(db.orders.group("customer").sum("pieces"))  # {'Asha': 2}
```

`sell()` gets the record with this key, and stores what the function did when it ends. If something raises, nothing of it happens, and if somebody else changed the same record first, it runs again. A rule looks at every record before it is stored, wherever it comes from. `@db.transaction` is for functions that have no single record at their centre.

With `asyncio`, the names are the same:

```python
import asyncio

from senorita.asyncio import db


async def dearest():
    async for product in db.products.sort("-price").limit(1):
        print(product.name)  # Office chair


asyncio.run(dearest())
```

Those who know MongoDB can also write what they are used to. A cluster is a folder with any number of databases, and without a folder, it keeps everything in memory, which is handy for tests:

```python
import senorita
from senorita import F

with senorita.open_cluster() as cluster:
    products = cluster["shop"]["products"]
    products.insert_one({"name": "Desk lamp", "price": 35, "tags": ["office", "light"]})
    products.update_one({"name": "Desk lamp"}, {"$inc": {"price": 5}})
    print(products.find_one((F.price < 100) & (F.tags == "office"))["price"])  # 40
```

## Limits

| | At most | Setting |
|---|---|---|
| A record | 16 MiB, and 100 dicts and lists in each other | `max_record_size`, `max_nesting_depth` |
| A transaction | 64 MiB of changes, on as many pages as fit into the cache, within a minute | `max_write_set`, `cache_size`, `max_txn_duration` |
| A query | 30 seconds, and 100 MiB held by a sort or a group | `query_timeout`, `sort_memory_limit` |
| A cursor | 10 minutes between two reads | `cursor_idle_timeout` |
| A group | 1,000,000 groups | none, it is fixed |
| A collection | 64 indexes, besides the one on `_id` | none, it is fixed |

What goes beyond a limit raises an error that names it. The [queries guide](docs/queries.md#what-is-not-there) lists the operators of MongoDB that Senorita does not have.

## Guides

| | |
|---|---|
| [First steps](docs/first-steps.md) | A class for beginners: from the first record to a small shop, with a look at what happens inside |
| [Queries](docs/queries.md) | What filters, updates, sorts and pipelines can hold, and what an index can serve |
| [Coming from pymongo](docs/from-pymongo.md) | Both side by side, what is different and why, and how to bring your data and your program |
| [API reference](docs/api.md) | Every class, method, setting and error |
| [FastAPI](docs/fastapi.md) | How to connect Senorita to a FastAPI application and use it there, step by step, up to the Windows service, with an [example](examples/fastapi/readme.md) |
| [Security](docs/security.md) | Input from users, encryption, keys, and what Senorita does not protect from |
| [Operations](docs/operations.md) | Backups, restoring, monitoring, and what to do when something is wrong |
| [Releases](docs/releases.md) and [upgrading](docs/upgrading.md) | Getting a release, checking it, and going from one to the next |
| [Versioning](docs/versioning.md) and [changelog](CHANGELOG.md) | What may change in which release, and what has changed |
| [Benchmarks](docs/benchmarks.md) | How fast it is, and how that was measured |
| [File format](docs/format.md) | Every byte on the disk |

## Configuration

A setting is an argument of `senorita.open_cluster()`, an environment variable such as `SENORITA_STORAGE__CACHE_SIZE`, or a line in `senorita.toml`. The first of these that has it wins. For `db`, the file is next to the program, and it has [two more sections](docs/api.md#the-setup-file), `[database]` and `[collections]`. For `open_cluster()`, it is in the cluster's folder. These are all settings there are, with their defaults:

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
|-- DuplicateKeyError               another record has this key, or this value of a unique index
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

| Version | What it brings |
|---|---|
| [1.0.1](https://github.com/code-hamster-rohit/senorita/milestone/1) | The same in cleaner code, and `pip install senorita` |
| [1.1](https://github.com/code-hamster-rohit/senorita/milestone/2) | Faster searches, above all for words in a list |
| [1.2](https://github.com/code-hamster-rohit/senorita/milestone/9) | A setting for nearly everything: for the whole project, one collection or one call, and also while the program runs |
| [1.3](https://github.com/code-hamster-rohit/senorita/milestone/3) | `bulk_write()`, CSV, and quicker imports |
| [1.4](https://github.com/code-hamster-rohit/senorita/milestone/4) | Records as classes, with types that are checked, functions that run after a change, and ids and types of your own |
| [1.5](https://github.com/code-hamster-rohit/senorita/milestone/5) | A folder for pictures, sound and films, which Senorita looks after |
| [1.6](https://github.com/code-hamster-rohit/senorita/milestone/6) | Indexes that create themselves, indexes on some of the records, and more operators |
| [1.7](https://github.com/code-hamster-rohit/senorita/milestone/7) | Compression, and a second program that reads while the first one writes |
| [Later](https://github.com/code-hamster-rohit/senorita/milestone/8) | A server for several programs and machines, with users and roles |

Behind each link are the issues of that version: what is missing today, and what is to be done about it. The order can change, and only the first one has a date. Do you miss something? [Open an issue](https://github.com/code-hamster-rohit/senorita/issues). What has no version yet is in [the plan](docs/design/plan.md#13-roadmap).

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
cargo test -p senorita-python
```

`pip install` compiles the engine, and has to run again after a change of the Rust code. The last line tests what connects the engine with Python, and needs the folder of Python's own `python315.dll` on the `PATH`. `HYPOTHESIS_PROFILE=ci` tests every property with 500 examples, and `SENORITA_TEST_SEEDS=200` makes the crash tests of the engine longer. `python benchmarks/pgo.py` builds a wheel like those of the releases (it needs `rustup component add llvm-tools`).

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

Senorita is licensed under the [Apache License 2.0](LICENSE). Its wheels also hold compiled code of other projects, under licenses that allow it: [THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt) names them.
