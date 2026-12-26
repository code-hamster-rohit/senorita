# Changelog

Every release of Senorita and what it changed. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the versions follow [semantic versioning](docs/versioning.md): what a version number promises, and what it does not, is there.

## [Unreleased]

## [1.0.0] - not released yet

The first stable release: an embedded document database for Python on Windows, with a durable storage engine in Rust. From this release on, the Python API, the file formats, the configuration and the error classes change only as [docs/versioning.md](docs/versioning.md) allows.

### What it has

- **Collections of records** (dicts) in databases, with a MongoDB-style query language: filter and update operators, projections, sorting, keyset pagination, aggregation pipelines, and `F` to build filters in Python.
- **A durable engine:** a B+tree of checksummed pages with a write-ahead log, group commit, checkpoints and crash recovery. Every commit is durable when it returns; the relaxed mode trades the last 100 ms for speed.
- **Transactions** with snapshot isolation: every read sees one moment, and conflicting writes fail with `WriteConflict` and are retried by `run_transaction`.
- **Indexes:** secondary, compound, unique and multikey, built while the collection is in use, and a planner that uses them; `explain()` shows how.
- **An asyncio API**, the same method for method as the synchronous one.
- **Security:** user input cannot become a query operator; encryption at rest of every page and log record (XAES-256-GCM or XChaCha20-Poly1305), with keys from the Windows account, a passphrase or an environment variable, a recovery key, and key rotation; limits on every resource a query can take; no stored or queried value in an error message or a log.
- **Operations:** online full and incremental backups, verified; restore to the end of a backup or to a moment the log archive reaches; `check`, `repair` and `salvage`; compaction; expiring records; read-only operation when the disk is full or damage is found; background scrubbing; migrations; metrics, structured and slow-query logs; and `doctor()`.
- **Speed:** records, keys, filters, groups and totals are handled in Rust on the stored bytes; lists of records come decoded out of the engine; reads by key, or by one value that an index has, take a fast path; query plans are cached; with asyncio, a small read that finds its records in the cache needs no thread; the log holds the bytes that changed.
- **Documented formats** ([docs/format.md](docs/format.md)) with compatibility fixtures that every later release must read, and an upgrade path ([docs/upgrading.md](docs/upgrading.md)).
- **Guides:** a class for [beginners](docs/first-steps.md), a page for those who come [from pymongo](docs/from-pymongo.md), and guides to [queries](docs/queries.md), [FastAPI](docs/fastapi.md) (with an example application), [security](docs/security.md) and [operations](docs/operations.md), and a [reference](docs/api.md) of the whole API.
- **Releases** for Windows on x86-64 and arm64, for CPython 3.15 with and without the GIL: wheels built with profile-guided optimisation on their own processor and tested there, a source distribution, SBOMs, and a Sigstore attestation of where each file was built ([docs/releases.md](docs/releases.md)).

### Changed, for code written against development builds

- The internal modules are private: `senorita.client`, `senorita.query`, `senorita.codec`, `senorita.keys`, `senorita.config`, `senorita.logs`, `senorita.names` and `senorita.ids` are now `senorita._client`, `senorita._query` and so on. Import from `senorita` instead; `senorita.ejson` and `senorita.errors` stay public, and `senorita.storage` is public and provisional.
- `senorita.open("data")` gives a `Database`, and creates the folder if it is missing. What it was before is `senorita.open_cluster()`, for several databases in one folder.
- A second `open` of a folder that the same program has open says so, and how to share the database.
- `Transaction.read()`, `write()`, `now()` and `in_transaction` are private: they were how a transaction's collections reach it.
- A collection's tree, and each index's tree, is created with the collection or the index, so the first writes of concurrent transactions into a new collection conflict only when they write the same key.
- A cluster now records the layout version of its trees in its catalog, and a cluster that a newer release laid out is refused before anything is written. Clusters of development builds without that record open as before.
- `run_transaction()` lets a transaction run alone after four conflicts, or if it is the last attempt. Of many transactions on the same record, all succeed.
- Leaving a `with cluster.transaction()` block after `rollback()` or `commit()` in it is no error.
- `Cursor.last_size` is private.
- A backup manifest of another format raises `IncompatibleFormatError`, not `ConfigurationError`.
- **A unique index compares only values that are there.** Any number of records can be without one: the field is missing, `None` or an empty list. Before, as in MongoDB, a missing field counted as `None`, and only one record could be without it. If a cluster of a development build has a unique index, run `repair()` once. The entry of a record without a value has a new form, and with the old one, this record could come twice in a sorted result.

### Added, since the development builds

- **`from senorita import db`:** the database of a program. It opens at its first use, and is closed when the program ends. All modules and threads share it.
- **A setup file for the program:** `senorita.toml` says where the database is, the key of each collection, its indexes, and when its records expire. What is missing is created when the database opens, and a word that is not known there, or a mistyped section, is an error that names the right one ([docs/api.md](docs/api.md#the-setup-file)). The mistyped name of a collection is an error, too, if the file has one like it.
- `Database.close()`, and databases in `with` blocks.
- **Short words for everyday work:** `db.products.add(name="Desk lamp", price=35)`, `get("Desk lamp")`, `where(t"price < 200").sort("-price").limit(10)`, `update(price=30)` and `delete()`; `count()`, `sum()`, `average()`, `min()`, `max()`, `distinct()` and `group()`, and `show()` for a table. What they give are `Record`s: dicts whose fields are attributes, too, as in `lamp.price`. Collections are attributes of their database: `db.products`. ([docs/api.md](docs/api.md#collection)).
- **Functions that change records:** below `@db.products.update`, a function gets a record that it can change, and is called with a key or a condition: `sell("Desk lamp", 2)`. Below `@db.transaction`, everything that a function does belongs together. Both run again after a conflict, and undo all of their changes if there is an error. `@db.products.rule` is for a function that says whether a record may be stored ([docs/api.md](docs/api.md#collectionupdate)).
- **The same for asyncio:** `from senorita.asyncio import db`, with `await db.products.get("Desk lamp")`, `async for`, and an `async def` below the three lines. It is the database of `senorita.db`, so a program can use both sides. `senorita.asyncio.open("data")` opens another one. A cluster of `open_async()` can be used in several event loops, too ([docs/api.md](docs/api.md#asyncio)).
- **Backups by themselves:** with `[backup] folder = "E:/backups"` in the setup file, a database makes one every day while the program runs, and deletes old ones. `every` and `keep` say it differently. `health()`, `doctor()` and the metrics tell if there is none ([docs/api.md](docs/api.md#the-setup-file)).
- **Missing indexes are pointed out:** if queries keep reading many records to find a few, `doctor()` and the log name the line for the setup file that makes them fast.
- **`python -m senorita init`** writes a setup file with comments.
- **Conditions and changes as Python, in t-strings:** `find(t"price < {limit} and 'office' in tags")` and `update_many(t"stock == 0", t"price *= 0.9")`. Every method that takes a filter or an update takes them, too. What stands in braces arrives as a value and is only compared, so nothing from outside can become a part of a condition ([docs/queries.md](docs/queries.md#a-filter-as-python)).
- The filter operators `$contains`, `$length` and `$truthy`: `in`, `len()` and truth as in Python.
- **A collection can have a key of its own:** `create_collection("products", key="name")`. Records are then found and kept by their name, as they are by `_id` otherwise. With `key="id"`, a record without one gets a short text such as `CotS5hxPSXeng4EH`, which `senorita.new_id()` makes, too.
- An index serves `'office' in tags`, `name.startswith('Desk')` and every regular expression with a fixed beginning.
- `import_ndjson()` and `senorita.ejson` read the files of `mongoexport`, too: an `ObjectId` becomes its text, and a `Decimal128` a `Decimal`.
- `Collection.find_one_and_replace()`, with the options of `find_one_and_update()`.
- `replace_one()` takes `sort`, as `update_one()` does.
- `find_one()` takes `skip` and `hint`, as `find()` does.
- `to_list(length)` on every cursor: at most `length` records, and the cursor stays open for the rest.
- `batch_size()` on the synchronous cursors, as on the asynchronous ones; on both it sets how many records each read of the engine fetches.
- `senorita.SenoritaDeprecationWarning`, for deprecations from now on.
- `BackupInfo.page_size`.
- `wal_archive` takes a `pathlib.Path` as well.
- `Explain`, which `Cursor.explain()` returns, is part of the API that versions cover.
- The Apache License 2.0.

### Fixed, since the development builds

- **A changed working directory:** after `os.chdir()`, a cluster that was opened with a relative path, as in `open("data")`, could not be written to any more.
- **Searches through an index on a field with arrays:** two conditions on the field, such as `(F.tags == "a") & (F.tags == "b")`, found nothing if different elements met them. And a record given with a tuple was stored with an array but not indexed by its elements, so that such a search missed it; `repair()` builds the index of an older cluster again, and `check(deep=True)` finds it.
- **Unique indexes** could lose the entry of a record, so that a search for its value did not find it: when a record with the same value was deleted or changed while the index was built, or when one `insert_many()` gave the value of an expired record to a new one and used the expired one's `_id` again. `check(deep=True)` finds such an index, and `repair()` builds it again. `insert_many()` could also overwrite one of its own records that way. And records that have expired are no reason any more to refuse a new unique index.
- **`truncate()`** at the moment when an index was made left entries without records in it.
- **Indexes on fields with long names** could not be made without a `name`.
- **Sorts that do not fit into memory** failed even if there was an index in their order. They use it now.
- **Functions that change records** (`@db.products.update`): changes that could not be stored, because of a rule or a unique index, are an error also if the function catches it the first time; they were lost without a word. If a function is called for many records and writes something else because of one that it only looked at, a change to that one by somebody else makes it run again. And a part of a stored record can be changed after it was put into another one.
- **Transactions** whose time ends while their commit waits are not committed any more, and one whose operation is interrupted with Ctrl+C is over. Reading in a transaction that has written much takes time only for what is read. `run_transaction()` refuses an `async def`, which it called without waiting for it.
- **Selections:** `now()` in a condition that stands in the braces of another one is the time at each use, not at the first.
- **Records that another thread changes while they are stored:** on free-threaded Python, this could end in a `PanicException` or store a damaged record. Now the record is stored whole, or the write raises `RuntimeError`, as Python does.
- **Decimals:** `$inc`, `$mul`, `$sum` and `$avg` take a float as Python shows it, so that `Decimal("35")` times 0.9 is 31.5, not 31.50000000000000077715611724.
- **Pipelines:** a stage that changes a field changes no other. Two fields that came from the same value, or two records from the same array, shared their dicts and lists. And a dict in `$project` and `$addFields` names fields inside a field, as in MongoDB: `{"$addFields": {"size": {"w": 5}}}` leaves the rest of `size` as it is. `$unset` reaches into arrays. A number in `$project` other than 1 and 0 needs `literal()` ([docs/queries.md](docs/queries.md#fields-in-fields)).
- **Expressions:** a float among decimals counts as Python shows it, `$mod` has the sign of the first number, and `$abs` keeps all digits of a decimal.
- **Sums of floats** in pipelines: `$sum` and `$avg` keep the rounding errors apart, as Python's `sum()` does. Ten times 0.1 is 1.0, not 0.9999999999999999.
- **Backups of encrypted clusters** hold every data key that was in use while they were made. Before, one could not be restored if keys were changed, or encryption was turned on, while it was made. Make a new full backup of such a cluster.
- **Files that are damaged, or were changed on purpose,** are refused as damage. Some of them raised another error, ended the process, or used up its memory or the disk. Fuzzing found most of these: a leaf cell with an unknown flag; page ids outside the file; a large value that is longer than the file can hold; a commit record with bytes after its last page, a page image of an unknown type, or more pages than a file can have; an incremental backup's pages file with pages out of order, an invalid page size, or a page beyond the end of the data; and a manifest that is nested too deeply.
- **Salvage** reports which collections lost a page with records, and that the list of applied migrations may be incomplete, if a page of the catalog cannot be read. It makes no backups any more: with `backup_folder` in the settings, one of the half-rescued cluster could take the place of the good ones.
- **Backups:** a copy of a backup can be restored if the way it was copied leaves empty folders out, as storage for objects and many archives do. The schedule no longer builds on a backup that lost a file, or whose manifest is damaged. A new cluster keeps its log until the archive has it, also if the folder of the archive is not there at first, and `health()` says how much is waiting. A manifest is checked before anybody relies on it. A failed backup leaves no empty folder. Pruning goes on if one folder cannot be deleted, and it ends also if two damaged manifests name each other. `restore()` and `verify_backup()` take `encryption="none"`.
- **Repair** works also if an index and the list of free pages are damaged at the same time. And `health()` names the worst of several troubles: damage hid a failed sync.
- **Exports** hold the records as they were at one moment, and the file gets its name once its contents are on the disk.
- **Imports** say which line is wrong, not only in which batch it is. They read files with a mark before the UTF-8 text, and sources that give bytes, such as `gzip.open()`. With `mode="replace"`, each batch is one commit, as in the other mode, which makes it about 13 times as fast on the disk. `insert_many()` and `add()` say which record an error is about.
- **Migrations** with `transaction=True` run again after a conflict. One that brings another database up to date no longer waits for ever.
- **Scrubbing** in the background misses no pages if a deep check runs at the same time.
- **Settings:** a `senorita.toml` that is nested too deeply or not in UTF-8, an integer given as `inf`, and a size of thousands of digits raise `ConfigurationError`.
- **Queries:** a projection that lists something other than names of fields, a hint that is not text, and a page token that Senorita did not make raise `ValidationError`. So does half of a surrogate pair, which JSON can bring as `"\ud800"`, in the name of a field or in a pattern. A `skip`, a `limit` or a batch size of 2^63 and more works as any other number.
- **Power losses, full disks and other programs:** if the power failed while a cluster recovered from a crash, its data could be damaged. A damaged log could lose commits without a word; that is `CorruptionError` now. And a full disk, or another program that had a file open for a moment, could keep a cluster from opening or make a checkpoint fail.
- **Pauses:** reads no longer wait for a checkpoint to reach the disk, nor commits for a long query to end. Everybody else goes on during `check()`, `compact()` and a change of the encryption, which stopped a large cluster for seconds or longer, and while the space of a very large record is freed.
- **Types:** a function under `@db.<collection>.update` keeps the types of its arguments and of what it returns, for type checkers and editors. Before, all of it was `Any`.
- **`asyncio`:** if opening is cancelled, as by a timeout, the cluster is closed again; it stayed open and locked. A cursor gives the records before an error first, and the error then. Two tasks that read from one cursor get an `InvalidOperation`, where some records came twice or not at all. And a call at the very moment when the cluster is closed no longer waits for ever.
- **Threads:** a read that has to wait for the disk no longer stops the other threads of the program, nor its event loop. And if several threads used a closed cluster and one of them closed it again, the program could stop for ever.
- **Settings:** a wrong value is a `ConfigurationError` that says which setting it is, in which file or environment variable. So is a misspelt option in Python, and one in a file or a variable is a warning; both say which name was probably meant. Some were a `TypeError` or an `OverflowError`, or were accepted. A `~` in an environment variable is the home folder, as in the file, and a program without a home folder can open a cluster, too. `unique` in the setup file no longer ends the expiry that a program gave to an index.
- **A cluster whose data file is missing** is a `CorruptionError` that says what to do. Before, the message was to pass `create=True`.
- **`from senorita import *`** no longer replaces Python's own `open()`. Write `senorita.open("data")`.
- **In-memory clusters:** a write that is interrupted with Ctrl+C leaves nothing behind.
- **Changing keys:** `encryption.enable()` and `rotate_data_key()` return once the log from before is gone, too. If a backup was being made or the log was archived, it could stay on the disk, readable without a key or with the old one, until the next checkpoint.
- **A disk that cannot read a sector** any more: this is `CorruptionError` now, as other damage is, and names the page. Scrubbing in the background writes the page again if it is in memory, and tells you otherwise. Before, it stopped there.
- **A disk that loses what was written:** a record could then be read as it was before its last change, until the program was started again. Now this is an error, and the cluster becomes read-only. Opening it again recovers everything from the log.
- **Speed:** a small cluster opens in 12 ms instead of 77, and one whose program was killed with a long log in a fifth of the time. A filter over a whole collection takes half the time, because the engine looks for the matches itself, and small queries take 5 to 60 % less. If several indexes could serve a query, the one that leads to the fewest records is used, and not the last one by name, which could take 2,000 times as long. A page of a sorted list that an index gives costs the same wherever it is, and `count()` reads only the index if that is enough. The newest records with one value, sorted by `_id`, need no more than the index on that value. Records whose keys come in order, as new ids do, take about half the space. `export_ndjson()` and `import_ndjson()` take a third less time for the JSON, and `uuid7()` takes 0.3 µs instead of 2.1. With `asyncio`, `to_list()` takes about half the time from some hundred records on.
- **Memory:** a query through an index held up to 4,096 records at once, however large they were. It holds about 4 MiB of them now.
- **Salvage and restoring:** a bad sector or a damaged beginning in a file of the log cost `salvage()` up to 64 MiB of commits; it costs only what was in it now. Going back to a moment needs time and space only for the log up to it, not for the whole archive.
- **Storage engines of your own:** a snapshot has one method more, `select()`. `senorita.storage.select_from_chunk()` does its work with `chunk()`. And `count()` takes a range and a limit: `lo`, `hi` and `most`. Another one, `documents()`, gives lists of decoded records, and `senorita.storage.documents_from_select()` does its work with `select()`.
