# API reference

Every public name of `senorita` 1.0. What a filter, an update, a projection, a sort and a
pipeline can hold is in [queries.md](queries.md), how to run a cluster in
[operations.md](operations.md), what has another name than in pymongo in
[from-pymongo.md](from-pymongo.md), and what may change in later releases in
[versioning.md](versioning.md).

This file is written by [build_api.py](build_api.py) from the signatures and docstrings of the
package: change those, then run `python docs/build_api.py`.

- [Opening a database](#opening-a-database)
- [Databases and collections](#databases-and-collections)
- [Selections and records](#selections-and-records)
- [What operations return](#what-operations-return)
- [Cursors](#cursors)
- [Building filters](#building-filters)
- [Transactions](#transactions)
- [Migrations](#migrations)
- [Backups](#backups)
- [Checks, repairs and maintenance](#checks-repairs-and-maintenance)
- [Encryption](#encryption)
- [Logs](#logs)
- [Identifiers](#identifiers)
- [Warnings](#warnings)
- [asyncio](#asyncio)
- [The setup file](#the-setup-file)
- [Settings](#settings)
- [Errors](#errors)
- [senorita.ejson](#senoritaejson)
- [senorita.storage](#senoritastorage)

Signatures use these short names:

| Name | Stands for |
|---|---|
| `Filter` | `{"price": 5}`, or a condition: `t"price < {limit}"`, or with [`F`](#f); `None`: all |
| `Update` | changes: `t"price *= {factor}"`, or operators in a dict: `{"$set": {"price": 5}}` |
| `Projection` | which fields to return: `{"name": 1}`, a list of names, or `None`: all of them |
| `Timeout` | seconds, or text such as `"500ms"` or `"2m"`; `None`: the setting `query_timeout` |
| `Doc` | `dict[str, Any]`: a record |
| `StrPath` | a `str` or a `pathlib.Path` |

## Opening a database

`from senorita import db` is all that a program needs. A database is in a folder, and one
process at a time has it open. All threads of that process can share it. The folder is a
cluster: it can hold several databases, and backups, checks and transactions are about all of
them together.

### senorita.db

The [`Database`](#database) that the program's [setup file](#the-setup-file) describes: `from
senorita import db`. Without a file, it is in the folder `data` next to the program. It opens
at its first use, so importing it does nothing yet, and it is closed when the program ends. All
modules and threads of the program can share it. After `db.close()`, the next use opens it
again, as the setup file is then.

### senorita.open

```python
senorita.open(
    folder: StrPath,
    *,
    create: bool = True,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **settings: Any,
) -> Database
```

Open the database in `folder`: `db = senorita.open("data")`. If the folder
is not there, it is created, or with `create=False`, that is an error. The
folder `":memory:"` is none: the database is in memory, and nothing is saved.

A program needs one database, as a rule. Then `from senorita import db` is
simpler: it opens itself, and all modules of the program can share it.

Close it at the end, or use it in a `with` block. If it is left open, it is
closed when the program ends. One process at a time can have a folder open. If
another one has it, this waits a second, because that one may be ending just now.

The settings come from `settings`, such as `cache_size="1GiB"`, from
environment variables and from a `senorita.toml` in the folder, which can also
say what the collections need. `config` takes the place of the last two.
`encryption` is an [`Encryption`](#encryption), or `"none"` if a new database need
not be encrypted.

### senorita.open_cluster

```python
senorita.open_cluster(
    path: StrPath | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **overrides: Any,
) -> Cluster
```

Open a cluster: a folder with any number of databases, where
`senorita.open()` gives just one.

* `senorita.open_cluster()` or `senorita.open_cluster(":memory:")`: in
  memory, nothing is saved.
* `senorita.open_cluster("./data")`: the durable `btree` engine. With
  `create=True` a missing cluster is created; an existing one is opened.

Configuration: `config` if given, otherwise `<path>/senorita.toml` (if
present), environment variables (`SENORITA_<SECTION>__<KEY>`) and
defaults; keyword overrides win. (What a setup file says about collections
is for `senorita.open()` and `senorita.db`.)

`encryption` is an [`Encryption`](#encryption), which opens an encrypted
cluster and encrypts a new one, or a value of the setting of that name:
`"none"` says that a new cluster need not be encrypted.

### Cluster

An open cluster: `cluster["shop"]` is its database `shop`.

Use it in a `with` block, or call `close()` at the end. All threads can
share one. A read works on a snapshot, so it never waits for a transaction.
Every write is a transaction: a single operation commits on its own, and
`transaction()` makes several of them one.

#### Cluster.config

*Property: `Config`.*

The settings that the cluster was opened with.

#### Cluster.closed

*Property: `bool`.*

Whether the cluster is closed.

#### Cluster.encryption

*Property: `ClusterEncryption`.*

Encryption at rest: its state, the recovery key and changing keys.

#### Cluster.database

```python
database(name: str) -> Database
```

A handle to a database. It is created on first write if it does not exist.

#### Cluster.list_databases

```python
list_databases() -> list[str]
```

The names of the databases, in order.

#### Cluster.create_database

```python
create_database(name: str, *, exist_ok: bool = False) -> Database
```

Create an empty database. Writing does not need this: the first write
creates the database and the collection that it goes to.

Raises `AlreadyExistsError` if the database exists, unless `exist_ok`.

#### Cluster.drop_database

```python
drop_database(name: str) -> bool
```

Drop a database and all its collections. Returns False if it did not exist.

#### Cluster.transaction

```python
transaction() -> Transaction
```

Begin a transaction, with snapshot isolation.

`with cluster.transaction() as txn:` commits when the block ends and
rolls back if it raises. Its reads see the database as it was when it
began, plus its own writes. Commit raises `WriteConflict` if another
transaction wrote the same records first: `run_transaction()`
retries that for you.

#### Cluster.run_transaction

```python
run_transaction(
    fn: Callable[..., T],
    /,
    *args: Any,
    max_retries: int = 5,
    **kwargs: Any,
) -> T
```

Run `fn(txn, *args, **kwargs)` in a transaction and commit it.

On `WriteConflict` the whole function runs again, in a new
transaction, at most `max_retries` more times (with a jittered
backoff); then the conflict is raised. While its last attempts run, no
other write is committed (for 5 seconds at most), so that they succeed.
Any other exception rolls back and propagates at once.

#### Cluster.stats

```python
stats() -> dict[str, Any]
```

How much there is: `databases`, `collections` and `records`. Also
the `engine`, how many snapshots are open (`open_snapshots`: those of
transactions and cursors), the age of the oldest in seconds
(`oldest_snapshot_age`), and the last error of the background work
(`maintenance_error`).

This counts every record, so it takes a while on a big cluster;
[`metrics()`](#clustermetrics) does not.

#### Cluster.close

```python
close() -> None
```

Close the cluster. From then on its operations raise
`InvalidOperation`, and closing it again does nothing. If a backup is
being made that the settings ask for, this waits until it is complete.

#### Cluster.backup

```python
backup(
    target: StrPath,
    *,
    incremental: bool = False,
    full_every: float | str | None = '7d',
    encryption: Encryption | None = None,
) -> BackupInfo
```

Copy the cluster into `target`, a missing or empty folder, while
it is in use. The copy is the state at the end of the call;
[`senorita.restore()`](#senoritarestore) makes a cluster of it.

`incremental=True` copies only what changed since the newest backup
in the same parent folder, which it needs from then on. It makes a full
backup if there is none, if one that it needs lost a file, or if the last
full one is older than `full_every` (`None`: any age will do).

A backup of an encrypted cluster is encrypted with the same keys, and
opens with what opens the cluster now, or with `encryption`.

#### Cluster.check

```python
check(deep: bool = False, *, strict: bool = True) -> dict[str, Any]
```

Look for damage. Returns a summary, or raises `CorruptionError` if
there is any.

This checks the structure of every tree (key order, page links, overflow
chains) and that the catalog fits the trees. `deep=True` also reads
every page from the disk, accounts for every page, and compares every
index with the records. Reads and writes go on meanwhile.

`strict=False` never raises for damage: the summary has `ok` and the
list of `problems`.

#### Cluster.repair

```python
repair() -> RepairReport
```

Fix what can be fixed without losing a record: build damaged or wrong
indexes again, and find lost space. Works while the cluster is
read-only because of the damage, and ends that if nothing is left.

Damage to the records themselves stays, and the report says so. Then
[`senorita.restore()`](#senoritarestore) a backup, or [`senorita.salvage()`](#senoritasalvage) what is
left.

#### Cluster.compact

```python
compact() -> CompactReport
```

Make the data file smaller: free what old versions and deleted
records take, and move pages from the end of the file into the gaps.

Worth it after deleting a lot, because new records reuse free space
anyway. Reads and writes go on meanwhile. It needs some room on the disk
for the log.

#### Cluster.health

```python
health() -> dict[str, Any]
```

Whether the cluster works. `status` is:

* `"ok"`.
* `"degraded"`: it can be used, but something needs attention:
  `maintenance_error`, `checkpoint_failure`, `archive_error` or
  `backup_error` says what.
* `"read-only"`: nothing can be written, because of `cause` (the disk
  is full, something is damaged, or a sync failed), with `reason`,
  `since` and `advice`.

#### Cluster.resume_writes

```python
resume_writes() -> None
```

Allow writing again after damage was found, without repairing it. For
somebody who knows that the damage does not matter, or who wants to
delete what is damaged.

#### Cluster.metrics

```python
metrics() -> dict[str, Any]
```

Numbers since the cluster was opened: how many operations of each
kind, how long they took (in seconds), commits, the cache, the log, the
disk and more. `latch` says how long the storage engine's latch was
held and waited for, by who held it: reads and commits pause while
anyone holds it. [`metrics_text()`](#clustermetrics_text) has the same for Prometheus.

#### Cluster.metrics_text

```python
metrics_text() -> str
```

[`metrics()`](#clustermetrics) in the text format of Prometheus, for an endpoint such
as `/metrics`.

#### Cluster.doctor

```python
doctor() -> list[Finding]
```

Look at how the cluster is deployed: the disk, the folder and who may
read it, the clock, encryption, backups and more. Changes nothing.
Returns the findings, the worst first; `str()` of one reads well.

## Databases and collections

Both are handles: making one touches nothing on the disk, and the first write creates what is
missing.

### Database

A database: `senorita.db`, `senorita.open("data")`, or `cluster["shop"]`.
Its collection `products` is `db.products`, or `db["products"]`, which works
for every name, also for one that this class uses itself, such as `name` or
`stats`.

It is only a handle, and all threads can share it. One that comes from a
transaction works in that transaction. Any other commits every operation on
its own.

What concerns the files as a whole, such as backups, checks and
transactions, is in its [`cluster`](#databasecluster): `db.cluster.backup("E:/backups")`.

#### Database.name

*Property: `str`.*

The database's name.

#### Database.cluster

*Property: `Cluster`.*

The cluster that it belongs to.

#### Database.collection

```python
collection(name: str) -> Collection
```

A handle to a collection. It is created on first write if it does not exist.

#### Database.close

```python
close() -> None
```

Close the database, and with it the cluster that it belongs to. From then
on its operations raise `InvalidOperation`. (`senorita.db` opens again
instead.)

#### Database.exists

```python
exists() -> bool
```

Whether the database exists. Making a handle does not create it.

#### Database.list_collections

```python
list_collections() -> list[str]
```

The names of its collections, in order.

#### Database.create_collection

```python
create_collection(
    name: str,
    *,
    key: str | None = None,
    exist_ok: bool = False,
) -> Collection
```

Create an empty collection. The first write to it would do so, too.

`key` is the field that identifies a record, `_id` if nothing is
said. No two records can have the same value there, and it never
changes. A record without it is refused, with two exceptions: `_id`
gets a UUID, and `id` a short text (see `senorita.new_id()`).

Raises `AlreadyExistsError` if the collection exists, unless
`exist_ok`, or if it has another `key`, which cannot be changed.

#### Database.drop_collection

```python
drop_collection(name: str) -> bool
```

Drop a collection and its records. Returns False if it did not exist.

#### Database.drop

```python
drop() -> bool
```

Drop this database and all its collections. False if it did not exist.

#### Database.rename

```python
rename(new_name: str) -> Database
```

Rename this database. Returns a handle with the new name.

`senorita.db` is the database whose name the setup file says, so change
the name there, too.

#### Database.transaction

```python
transaction(function: Callable = ..., /) -> Callable
```

For the line above a function whose changes belong together: all of them
are stored, or none if there is an error:

```python
@db.transaction
def transfer(sender, receiver, amount):
    db.accounts.where(name=sender).update(t"balance -= {amount}")
    db.accounts.where(name=receiver).update(t"balance += {amount}")

transfer("Asha", "Ravi", 200)
```

In the function, everything that is done with `db` belongs to the
transaction, also in the functions that it calls. It reads the database as
it was at the beginning, with its own changes. A thread that it starts does
not take part.

If somebody else has changed the same records in the meantime, the function
runs again. So it should do nothing outside of the database that must not
happen twice, such as sending a mail: do that after it. For a change that
begins with a record, `@db.<collection>.update` is simpler (see
[`Collection.update()`](#collectionupdate)).

(`cluster.transaction()` is for a `with` block.)

#### Database.migrate

```python
migrate(migrations: Sequence[Migration]) -> list[AppliedMigration]
```

Apply the `migrations` that this database has not had yet, by version,
and return those (see [`Migration`](#migration)).

Pass the whole list at every start of the program. If one that was
applied is missing or has another name, this raises
`InvalidOperation` and changes nothing.

#### Database.migrations

```python
migrations() -> list[AppliedMigration]
```

The migrations that were applied, by version.

#### Database.stats

```python
stats() -> dict[str, Any]
```

How many `collections` and `records` it has. This counts every
record.

### Collection

A collection of records: `db.products`, or `db["products"]` for a name
that `Database` uses itself. It is only a handle, and all threads can share
it.

There are two ways to work with one, and they can be mixed. The short words
are `add()`, `get()`, `where()`, `update()` and `delete()`, with
conditions and changes in t-strings:

```python
db.products.add(name="Desk lamp", price=35)
for product in db.products.where(t"price < 200").sort("-price"):
    print(product.name)
```

The others are named as in pymongo: `insert_one()`, `find()`,
`update_many()`. They have more options, and give plain dicts.

Every write is atomic. Those that change several records apply all of their
changes or none. Only `import_ndjson()` works in batches.

`timeout` limits the time of one call, in seconds or as `"5s"`
(`float("inf")`: no limit). Without it, `query_timeout` applies. An
operation that runs out of time raises `ResourceLimitExceeded`, and a
write has then written nothing.

#### Collection.add

```python
add(record: Any = ..., /, **values: Any) -> Record | list[Record]
```

Add a record: `add(name="Desk lamp", price=35)`, or `add(record)` for
a dict. Gives back the record as it is stored, with its key.

`add(records)` adds all records of a list, or none if there is an error,
and gives back a list. This is much faster than one after another.

If the collection does not exist, this creates it. Its records then get an
`id`, a short text such as `CotS5hxPSXeng4EH`, unless it was created
with another key (see [`Database.create_collection()`](#databasecreate_collection)). What was
passed in is not changed.

#### Collection.get

```python
get(key: Any = ..., /, **values: Any) -> Record | None
```

The record with this key, or `None` if there is none:
`get("Desk lamp")`.

Also the first record that matches a condition, `get(t"price > {limit}")`,
or that has these values, `get(email=address)`. `where()` finds all of
them.

#### Collection.where

```python
where(*conditions: Template | Condition, **values: Any) -> Selection
```

The records that match: `where(t"price < {limit} and stock > 0")`, or
`where(name="Desk lamp")` for fields with their values.

A condition is Python in a t-string: the text names fields, and what
stands in braces is a value. (Conditions made with `F` work as well.)
If there are several, a record has to meet all of them. Nothing is read
before the selection is used.

#### Collection.all

```python
all() -> Selection
```

Every record. Reading does not need it: `db.products.count()` is
enough. `update()` and `delete()` do, so that a forgotten `where()`
cannot change everything: `db.products.all().delete()`.

#### Collection.sort

```python
sort(*fields: str | Field | Descending) -> Selection
```

In the order of a field: `sort("price")`, or `sort("-price")` for the
highest first. With several, `sort("city", "-age")`, the later ones
decide where the earlier ones are equal.

#### Collection.limit

```python
limit(count: int) -> Selection
```

At most `count` records.

#### Collection.skip

```python
skip(count: int) -> Selection
```

Without the first `count` records.

#### Collection.only

```python
only(*fields: str) -> Selection
```

Records with nothing but these fields: `only("name", "price")`. The
rest is not even read into Python, which is faster with big records.

#### Collection.first

```python
first() -> Record | None
```

The first record, or `None` if there is none.

#### Collection.show

```python
show(count: int = 20) -> None
```

Print the first `count` records as a table, and how many more there
are.

#### Collection.count

```python
count(filter: Filter = None, *, timeout: Timeout = None) -> int
```

How many records match `filter`; without one, how many there are.
It uses indexes as [`find()`](#collectionfind) does.

#### Collection.sum

```python
sum(field: str) -> Any
```

The sum of the numbers in `field`, 0 if there are none. A record
without the field does not count, a list counts for each of its elements,
and anything else that is no number is an error.

#### Collection.average

```python
average(field: str) -> Any
```

The average of the numbers in `field`, or `None` if there are none
(see [`sum()`](#collectionsum)).

#### Collection.min

```python
min(field: str) -> Any
```

The least value of `field`, the first in the order of [`sort()`](#collectionsort), or
`None` if no record has one. A list counts for each of its elements.

#### Collection.max

```python
max(field: str) -> Any
```

The greatest value of `field`, or `None` if no record has one (see
[`min()`](#collectionmin)).

#### Collection.distinct

```python
distinct(field: str, filter: Filter = None, *, timeout: Timeout = None) -> list[Any]
```

The different values of `field`, in order. An array counts for each of
its elements.

#### Collection.group

```python
group(*fields: str) -> Groups
```

The records by the value of a field, to count or add up each group:
`db.orders.group("product").sum("pieces")` is a dict from each product to
the sum of its pieces.

With several fields, the keys are tuples. A record with a list in the
field is in the group of each of its elements. One that has no value there
is in the group `None`. Values that are the same for a dict, such as 1, 1.0
and `True`, are one group; with `$group` in [`aggregate()`](#collectionaggregate),
`True` has its own.

#### Collection.update

```python
update(function: Callable, /) -> Callable
```

For the line above a function that changes records:

```python
@db.products.update
def sell(product, pieces):
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces)

sell("Desk lamp", 2)
```

The function gets a record, which it can change, and then its own arguments.
It is called with the key of the record, or with the record itself, and
gives back what the function returns. Called with a condition, as in
`discount(t"'office' in tags", 10)`, or with a selection, it goes through
all records that match, and gives back how many they were.

All of its changes are stored together, also those in other collections, or
none if there is an error: it is a transaction (see
[`Database.transaction()`](#databasetransaction)), and runs again if somebody else has changed
the same records in the meantime.

To give records new values, a function is not needed:
`where(...).update(price=30)` does it (see [`Selection.update()`](#selectionupdate)).
`db.products.update(price=30)` is refused, so that a forgotten `where()`
cannot change everything. `all().update(price=30)` is for every record.

#### Collection.rule

```python
rule(function: Callable = ..., /) -> Callable
```

For the line above a function that says whether a record may be stored:

```python
@db.products.rule
def stock_must_not_be_negative(product):
    return product.stock >= 0
```

From then on, this program asks it about every record before it is stored
here, whichever method stores it. If the answer is `False`, or another value
that counts as false, nothing is stored, and the error is made of the
function's name: `products: stock must not be negative`. A rule may also
raise an error of its own. One that returns nothing (`None`) accepts the
record.

It gets the record as it would be, and can read others, but not change any.
Records that are stored already are only checked when they change. It goes by
the collection's name, so after a [`rename()`](#collectionrename) it needs the new one.

#### Collection.delete

```python
delete(*what: Any, **values: Any) -> NoReturn
```

Refused, so that a forgotten `where()` cannot delete everything: use
[`Selection.delete()`](#selectiondelete) as `where(...).delete()`, or `all().delete()`
for every record.

#### Collection.name

*Property: `str`.*

The collection's name.

#### Collection.database

*Property: `Database`.*

The database that it belongs to.

#### Collection.full_name

*Property: `str`.*

`database.collection`.

#### Collection.insert_one

```python
insert_one(record: Mapping[str, Any]) -> InsertOneResult
```

Insert one record. `_id` is generated (UUIDv7) when missing.
(A collection can have another key: see `Database.create_collection()`.)

The caller's dict is not modified.

#### Collection.insert_many

```python
insert_many(records: Iterable[Mapping[str, Any]]) -> InsertManyResult
```

Insert records atomically: if any one fails, none is inserted. A note of
the error says which one it was.

#### Collection.find

```python
find(
    filter: Filter = None,
    projection: Projection = None,
    *,
    sort: Any = None,
    skip: int = 0,
    limit: int = 0,
    hint: str | None = None,
    after: str | None = None,
    timeout: Timeout = None,
) -> Cursor
```

Return a lazy cursor over matching records (`limit=0` means no limit).

`filter` is a dict (`{"status": "new"}`) or a condition built with
`F` (`F.price < 100`). Operators in a dict need `trusted()`, so
that outside input cannot become one (`strict_values`).

`sort` is a field, `"price"`, or `"-price"` for the highest first, or a
list of them. Without it, the order is unspecified (pages go in `_id` order).
`after` continues from a previous page's `cursor.last_token`.
`hint` forces a plan: an index name, `"_id_"` or `"$natural"`.

#### Collection.find_one

```python
find_one(
    filter: Filter = None,
    projection: Projection = None,
    *,
    sort: Any = None,
    skip: int = 0,
    hint: str | None = None,
    timeout: Timeout = None,
) -> dict[str, Any] | None
```

The first record `find()` would return with the same arguments, or
`None`.

#### Collection.aggregate

```python
aggregate(
    pipeline: Sequence[Mapping[str, Any]],
    *,
    hint: str | None = None,
    timeout: Timeout = None,
) -> AggregationCursor
```

Run an aggregation pipeline: a list of stages, such as
`{"$match": {"status": "paid"}}`.

`$match`, `$sort`, `$skip` and `$limit` at its start use indexes.

#### Collection.export_ndjson

```python
export_ndjson(target: Any, filter: Filter = None) -> int
```

Write matching records as NDJSON (extended JSON) in `_id` order: all as
they were at one moment, whatever others write meanwhile.

`target` is a file path or a text file. Memory use stays constant,
and there is no time limit. Returns the number of records written.

#### Collection.import_ndjson

```python
import_ndjson(
    source: Any,
    *,
    batch_size: int = 1000,
    mode: str = 'insert',
    start_line: int = 1,
) -> ImportResult
```

Insert records from NDJSON (extended JSON), in atomic batches.

`source` is a file path or an open file. `mode="replace"` replaces the
records whose `_id` exists already. If a batch fails, a note of the
error says which line it was, how many records were imported before the
batch, and with which `start_line` to go on.

#### Collection.update_one

```python
update_one(
    filter: Filter,
    update: Update,
    *,
    upsert: bool = False,
    sort: Any = None,
    timeout: Timeout = None,
) -> UpdateResult
```

Change the first record that matches, with update operators such as
`{"$set": {"status": "paid"}}`. `sort` says which one is the first.

With `upsert=True`, a record is inserted if none matches: the values
that `filter` compares with for equality, changed by `update`.

#### Collection.update_many

```python
update_many(
    filter: Filter,
    update: Update,
    *,
    upsert: bool = False,
    timeout: Timeout = None,
) -> UpdateResult
```

Change every record that matches, all of them in one commit (see
[`update_one()`](#collectionupdate_one)).

#### Collection.replace_one

```python
replace_one(
    filter: Filter,
    replacement: Mapping[str, Any],
    *,
    upsert: bool = False,
    sort: Any = None,
    timeout: Timeout = None,
) -> UpdateResult
```

Replace a whole record, keeping its `_id`. With `sort`, the
first match in that order is the one replaced.

#### Collection.find_one_and_replace

```python
find_one_and_replace(
    filter: Filter,
    replacement: Mapping[str, Any],
    *,
    projection: Projection = None,
    sort: Any = None,
    upsert: bool = False,
    return_document: ReturnDocument = ReturnDocument.BEFORE,
    timeout: Timeout = None,
) -> dict[str, Any] | None
```

Atomically replace one record, keeping its `_id`, and return it as
[`find_one_and_update()`](#collectionfind_one_and_update) does.

#### Collection.find_one_and_update

```python
find_one_and_update(
    filter: Filter,
    update: Update,
    *,
    projection: Projection = None,
    sort: Any = None,
    upsert: bool = False,
    return_document: ReturnDocument = ReturnDocument.BEFORE,
    timeout: Timeout = None,
) -> dict[str, Any] | None
```

Atomically update one record and return it: as it was before, or, with
`return_document=ReturnDocument.AFTER`, as it is now.

Returns `None` if there is no such record: none matched, or an upsert
inserted one, which did not exist before.

#### Collection.delete_one

```python
delete_one(filter: Filter, *, sort: Any = None, timeout: Timeout = None) -> DeleteResult
```

Delete the first record that matches. `sort` says which one is the
first.

#### Collection.delete_many

```python
delete_many(filter: Filter, *, timeout: Timeout = None) -> DeleteResult
```

Delete every matching record. `delete_many({})` empties the collection
(`truncate()` does it at once, whatever its size).

#### Collection.find_one_and_delete

```python
find_one_and_delete(
    filter: Filter,
    *,
    projection: Projection = None,
    sort: Any = None,
    timeout: Timeout = None,
) -> dict[str, Any] | None
```

Atomically delete one record and return it, or `None` if none
matches.

#### Collection.create_index

```python
create_index(
    keys: Any,
    *,
    unique: bool = False,
    name: str | None = None,
    expire_after: float | str | None = None,
) -> str
```

Create an index and return its name.

`keys` is `"field"`, or several: `["a", "-b"]`, `[("a", ASC), ("b", DESC)]`
or `{"a": 1, "b": -1}`. A field that holds an array is indexed by each of its
elements.

With `unique=True`, no two records can have the same values. A write
that would change that raises `DuplicateKeyError`, and so does this
call if there are such records already. Only values that are there are
compared: any number of records can be without one (the field is missing,
`None` or an empty list), also without one of several.

Reads and writes go on while the index is built, and queries use it once
it is complete. Creating an identical index again does nothing. Not
allowed inside a transaction.

With `expire_after` (seconds, or text such as `"30m"` or `"7d"`),
records expire that long after the date and time in the field, which
must be the only one. They are hidden at once and deleted soon after. A
record without a date there never expires.

#### Collection.set_expire_after

```python
set_expire_after(name: str, expire_after: float | str | None) -> None
```

Change when records expire by the index `name`, or, with `None`,
that they do (see [`create_index()`](#collectioncreate_index)).

#### Collection.drop_index

```python
drop_index(name: str) -> None
```

Drop the index called `name`.

#### Collection.drop_indexes

```python
drop_indexes() -> None
```

Drop every index except the one on the key (`_id`).

#### Collection.list_indexes

```python
list_indexes() -> list[dict[str, Any]]
```

Every index that is complete, the built-in one on the collection's key
(`_id`) first. Each has a `name`, its `key` (pairs of a field and a
direction), `unique`, `multikey` (whether a field held an array) and,
if it was given, `expire_after` in seconds.

#### Collection.drop

```python
drop() -> bool
```

Drop the collection with its records and indexes. Returns False if it
did not exist.

#### Collection.truncate

```python
truncate() -> int
```

Delete every record but keep the collection. Returns how many were removed.

#### Collection.rename

```python
rename(new_name: str) -> Collection
```

Rename within the same database. Returns a handle with the new name.

#### Collection.exists

```python
exists() -> bool
```

Whether the collection exists. Making a handle does not create it.

#### Collection.stats

```python
stats() -> dict[str, Any]
```

`records`: how many there are, and `size_bytes`: how many bytes they
take as they are stored. This reads every record.

## Selections and records

What the short words of a collection give.

### Selection

Some records of a collection: what [`Collection.where()`](#collectionwhere) gives.

It reads nothing before it is used, and can be used again, each time on the
records as they are then:

```python
cheap = db.products.where(t"price < 100").sort("price")
for product in cheap.limit(10):
    print(product.name, product.price)
print(cheap.count())
```

`where()`, `sort()`, `limit()`, `skip()` and `only()` give a new
selection each, and it does not matter in which order they are written: first
come the conditions, then the order, then `skip()` and `limit()`. All other
words are about the records that are left. `if selection:` asks whether
there is any.

It shares these words with `Collection`: [`where()`](#collectionwhere),
[`all()`](#collectionall), [`sort()`](#collectionsort), [`limit()`](#collectionlimit),
[`skip()`](#collectionskip), [`only()`](#collectiononly), [`first()`](#collectionfirst),
[`show()`](#collectionshow), [`count()`](#collectioncount), [`sum()`](#collectionsum),
[`average()`](#collectionaverage), [`min()`](#collectionmin), [`max()`](#collectionmax),
[`distinct()`](#collectiondistinct), [`group()`](#collectiongroup).

#### Selection.update

```python
update(*changes: Template, **values: Any) -> int
```

Change these records, all of them in one commit, and return how many
they are: `update(price=30)` for new values, or
`update(t"price *= {factor}; tags.append('sale')")`.

A change is Python in a t-string: the text names fields, and what stands
in braces is a value. If there are several, each record gets them one
after another, the new values last. A record that would not change is
left alone, and counted.

#### Selection.delete

```python
delete() -> int
```

Delete these records, all of them in one commit, and return how many
they were.

### Groups

Records by the value of a field: what `group()` gives. Each word answers
with a dict, from the value to what it comes to in its group, in the order of
the values:

```python
db.orders.group("product").sum("pieces")  # {"Desk lamp": 5, "Mug": 12}
db.orders.group("city", "product").count()  # {("Pune", "Mug"): 3, ...}
```

#### Groups.count

```python
count() -> dict[Any, int]
```

How many records each group has.

#### Groups.sum

```python
sum(field: str) -> dict[Any, Any]
```

The sum of the numbers in `field` (see [`Collection.sum()`](#collectionsum)).

#### Groups.average

```python
average(field: str) -> dict[Any, Any]
```

The average of the numbers in `field` (see
[`Collection.average()`](#collectionaverage)).

#### Groups.min

```python
min(field: str) -> dict[Any, Any]
```

The least value of `field` (see [`Collection.min()`](#collectionmin)).

#### Groups.max

```python
max(field: str) -> dict[Any, Any]
```

The greatest value of `field` (see [`Collection.max()`](#collectionmax)).

#### Groups.distinct

```python
distinct(field: str) -> dict[Any, list[Any]]
```

The different values of `field` (see [`Collection.distinct()`](#collectiondistinct)).

### Record

A record as [`Collection.get()`](#collectionget), [`Collection.where()`](#collectionwhere) and the other
short words give it: a dict whose fields are attributes, too. `lamp.price`
is `lamp["price"]`, and `user.address.city` works as well. (A field that
is named like a method of dicts, such as `items`, needs the brackets.)

It is a copy of what is stored. A change to it would be lost, so it refuses
every change, also in the lists and dicts inside it. To change the record that
is stored, use `where(...).update(...)`. `copy()` makes a plain dict, to do
with as you like.

## What operations return

### InsertOneResult

What `insert_one()` returns.

- `inserted_id: Any`: The record's `_id`: its own, or the one generated for it.

### InsertManyResult

What `insert_many()` returns.

- `inserted_ids: list[Any]`: The `_id` of every record, in the order in which they were given.

### UpdateResult

What updates and replacements return.

- `matched_count: int`: How many records matched the filter.
- `modified_count: int`: How many of them are different now.
- `upserted_id: Any`: The `_id` of the record that an upsert inserted.

### DeleteResult

What `delete_one()` and `delete_many()` return.

- `deleted_count: int`: How many records were deleted.

### ReturnDocument

Which version of a record `find_one_and_update()` and
`find_one_and_replace()` return.

- `ReturnDocument.BEFORE`: The one before the change.
- `ReturnDocument.AFTER`: The one after it.

### ImportResult

What `import_ndjson()` did.

- `inserted: int`: How many records were inserted.
- `replaced: int`: How many replaced one with the same `_id` (`mode="replace"`).
- `lines: int`: The number of the last line that was read.

## Cursors

### Cursor

The records that match, one after another: `for record in cursor`.

The query is checked when the cursor is created, and runs when the first
record is asked for. Until then, `sort`, `skip`, `limit`, `hint` and
`after` can be chained. `query_timeout` limits the time that it spends
looking for records; the time between them does not count.

To go through pages, pass the `last_token` of one to
`find(..., after=token)` for the next, with the same filter and sort.

#### Cursor.sort

```python
sort(key_or_list: Any, direction: int | None = None) -> Self
```

Set the order: `"price"`, or `"-price"` for the highest first. The same as
`("price", DESC)` or `-F.price`. Or a list of them, where the later ones
decide if the earlier ones are equal. Records with equal values come in the
order of their key, the `_id`.

#### Cursor.skip

```python
skip(count: int) -> Self
```

Leave out the first `count` records. They are read all the same, so
for paging [`after()`](#cursorafter) is faster.

#### Cursor.limit

```python
limit(count: int) -> Self
```

Return at most `count` records; 0 means no limit.

#### Cursor.hint

```python
hint(index: str) -> Self
```

Force a plan: an index name, `"_id_"` or `"$natural"` (full scan).

#### Cursor.after

```python
after(token: str) -> Self
```

Continue after the position a previous page's `last_token` marks.

Use the same filter and sort as that page. Without a sort, pages go in
`_id` order.

#### Cursor.last_token

*Property: `str | None`.*

Token for the next page: the position of the last record returned.

`None` until a record has been returned. Needs a defined order: a
`sort`, or a cursor created with `after`.

#### Cursor.explain

```python
explain() -> Explain
```

Run the query, and report the plan and the work it did. The cursor
itself stays as it is, and so does its time limit.

#### Cursor.close

```python
close() -> None
```

#### Cursor.batch_size

```python
batch_size(count: int) -> Self
```

Records read from the engine at a time: by default 64, doubling up
to 4,096. Set it before the first record is read.

#### Cursor.to_list

```python
to_list(length: int | None = None) -> list[dict[str, Any]]
```

The records not read yet. With `length`, at most that many, and
the cursor stays open for the rest.

### AggregationCursor

What a pipeline returns, one record after another.

The pipeline is checked when the cursor is created. `$match`, `$sort`,
`$skip` and `$limit` at its start run as one `find()`, so they use
indexes; `explain()` shows that part. Without a `$sort` the order is
unspecified. The whole pipeline, its lookups included, shares one time
limit.

#### AggregationCursor.batch_size

```python
batch_size(count: int) -> Self
```

How many records the `find()` at the start reads at a time.

#### AggregationCursor.close

```python
close() -> None
```

Stop iterating and release the cursor's snapshot, at once.

#### AggregationCursor.explain

```python
explain() -> dict[str, Any]
```

`find`: what the stages at the start did, with the keys of
[`Explain`](#explain). `stages`: the names of those after them.

#### AggregationCursor.to_list

```python
to_list(length: int | None = None) -> list[dict[str, Any]]
```

The records not read yet. With `length`, at most that many, and
the cursor stays open for the rest.

### Explain

What a query did: returned by `Cursor.explain()`.

- `plan: str`: `"IDHACK"` (records by their `_id`), `"IXSCAN"` (a part of an index), `"COLLSCAN"` (every record, or a range of `_id`) or `"EOF"` (nothing to read).
- `winning_index: str | None`: The index that was used.
- `bounds: dict[str, Any]`: What part of it, by field.
- `reverse: bool`: Whether it was read backwards.
- `sort_in_memory: bool`: Whether the records had to be sorted. An index in the right order saves that.
- `keys_examined: int`: How many entries of the index, or how many `_id`, were looked at.
- `records_examined: int`: How many records were read. Many more than `returned` ask for an index.
- `returned: int`: How many records matched.
- `candidates: list[dict[str, Any]]`: The indexes that could serve it, the best one by the rules first, with their `score`. If it took more than the rules to choose, `entries` says how many each of them has to go through, as far as they were counted.

#### Explain.to_dict

```python
to_dict() -> dict[str, Any]
```

The same as a dict, for a log or as JSON.

## Building filters

### F

`F.price` stands for the field `price` in a filter: `find(F.price < 1000)`. `F["size.width"]`
is a path as text. Each is a [`Field`](#field).

### Field

A field of a record, to compare or sort by. `str(field)` is its path.

Any other attribute is a field inside this one: `F.address.city`.

#### Field.in_

```python
in_(values: Iterable[Any]) -> Condition
```

Equal to one of `values`.

#### Field.not_in

```python
not_in(values: Iterable[Any]) -> Condition
```

Equal to none of `values`, or missing.

#### Field.contains

```python
contains(value: Any) -> Condition
```

An array with an element equal to `value`. (Not a text search: see `matches`.)

#### Field.exists

```python
exists(present: bool = True) -> Condition
```

The record has this field, even if it is `None` (`exists(False)`: it has not).

#### Field.matches

```python
matches(pattern: str | re.Pattern[str], flags: str = '') -> Condition
```

Text that the regular expression `pattern` matches anywhere.

`flags`: `i` ignore case, `m` multi-line, `s` dot matches
newline, `x` verbose. Matching takes linear time, so no pattern can
freeze a query. To look for outside input as plain text, escape it:
`F.name.matches(re.escape(text))`.

#### Field.elem_match

```python
elem_match(condition: Condition | Mapping[str, Any] | Trusted) -> Condition
```

An array with one element that meets the whole `condition`.

For an array of dicts, a filter on their fields:
`F.items.elem_match((F.sku == "x") & (F.qty > 1))`. For an array of
values, operators: `F.scores.elem_match(trusted({"$gte": 80, "$lt": 90}))`.

### Condition

A filter built with `F`. `spec` is the same filter as a dict.

### senorita.literal

```python
senorita.literal(value: Any) -> Literal
```

Mark `value` as plain data (see [`Literal`](#literal)).

### Literal

A value that is only ever data, never read as operators or expressions.

Use it for outside input: `find({"password": literal(user_input)})`
cannot be turned into `{"$ne": ""}` by an attacker (operator injection),
and `{"$addFields": {"note": literal(user_input)}}` stays text even if it
says `"$password"`.

### senorita.trusted

```python
senorita.trusted(operators: Mapping[str, Any]) -> Trusted
```

Mark one dict of operators as written by your code (see [`Trusted`](#trusted)).

Never pass it a dict that came from outside: that is what it vouches for.

### Trusted

One dict of operators that the application's own code wrote.

It covers the operators of that dict and nothing inside it: a value stays
a value, and another dict of operators further in needs its own mark:

```python
{"items": trusted({"$elemMatch": {"sku": sku, "qty": trusted({"$gt": 1})}})}
```

So `sku` may still be outside input here. For the same reason a whole
filter cannot be marked.

### ASC

`1`: in ascending order, in a sort or an index.

### DESC

`-1`: in descending order.

## Transactions

### Transaction

Operations that are applied together or not at all, with snapshot isolation:
`txn["shop"]["orders"].insert_one(...)`.

Reads see the database as it was when the transaction began, plus the
transaction's own writes. Writes are buffered privately and applied
atomically at commit. If another transaction committed a write to the
same records first, commit raises `WriteConflict` and applies nothing.

Use it as a context manager: leaving the block commits, unless you have called
`rollback()` in it, and an exception rolls back.
`cluster.run_transaction()` also retries conflicts. A
transaction belongs to one thread (or task): using it from two at once
raises `InvalidOperation`.

#### Transaction.cluster

*Property: `Cluster`.*

The cluster that it belongs to.

#### Transaction.active

*Property: `bool`.*

True until the transaction commits or rolls back.

#### Transaction.database

```python
database(name: str) -> Database
```

A handle to a database whose operations run in this transaction.

#### Transaction.list_databases

```python
list_databases() -> list[str]
```

The names of the databases, as the transaction sees them.

#### Transaction.commit

```python
commit() -> None
```

Apply every write atomically. Raises `WriteConflict`, and applies
nothing, if another transaction committed a conflicting write first.
The transaction is over either way.

#### Transaction.rollback

```python
rollback() -> None
```

Discard every write. Does nothing if the transaction is already over.

## Migrations

### Migration

```python
senorita.Migration(
    version: int,
    name: str,
    up: Callable[[Any], Any],
    transaction: bool = False,
)
```

One change. `up` gets the database and changes it.

With `transaction=True` everything that `up` does commits together with
the note that it was done, so it happens exactly once. If somebody else
changes the same records meanwhile, nothing of it is kept, and `up` runs
again. Building indexes is not possible in a transaction, and a transaction
holds at most `max_write_set`. Without it, a crash in between runs `up`
again: write it so that this does no harm.

With `senorita.open_async()`, `up` may be an `async def`.

- `version: int`: Its place in the order: 1 or more, and higher than all that were applied before it.
- `name: str`: What it does, in a few words. The database remembers it.
- `up: Callable[[Any], Any]`: Gets the [`Database`](#database) and changes it.
- `transaction: bool`: Whether all of it happens in one transaction.

### AppliedMigration

A migration that a database remembers.

- `version: int`: Its version.
- `name: str`: Its name.
- `applied: datetime`: When it was applied.

## Backups

[operations.md](operations.md) says when to take which backup, and how to restore one.

### senorita.list_backups

```python
senorita.list_backups(folder: StrPath) -> list[BackupInfo]
```

The complete backups in `folder`, the oldest first. One whose manifest
cannot be read is left out, with a warning in the log.

### senorita.verify_backup

```python
senorita.verify_backup(
    backup: StrPath,
    *,
    drill: bool = False,
    encryption: Encryption | str | None = None,
) -> BackupInfo
```

Compare every file of a backup, and of those it builds on, with their
manifests. Raises `CorruptionError` if something is wrong.

`drill=True` also restores it into a temporary folder and checks every
tree and index there. That needs `encryption` if the backup is encrypted,
and as much space as the cluster.

### senorita.prune_backups

```python
senorita.prune_backups(
    folder: StrPath,
    *,
    daily: int = 7,
    weekly: int = 4,
    monthly: int = 12,
    archive: StrPath | None = None,
    dry_run: bool = False,
) -> list[Path]
```

Delete old backups in `folder`. Returns the folders that went, or with
`dry_run` those that would.

Of the last `daily` days, `weekly` weeks and `monthly` months that have
backups, the newest one is kept, and so is everything that those build on.
The newest backup always stays. Backups that were never completed go once
they are a day old.

`archive` is the cluster's `wal_archive`: what is older than the oldest
backup left goes there, too.

### senorita.restore

```python
senorita.restore(
    backup: StrPath,
    target: StrPath,
    *,
    until: datetime | str | int | None = None,
    archive: StrPath | None = None,
    encryption: Encryption | str | None = None,
    check: bool = True,
) -> RestoreResult
```

Make the cluster that `backup` holds in `target`, an empty or missing
folder. The backup stays as it is.

`backup` is one backup, or a folder of them: then the newest one is used,
or with `until` the newest one from before. The backups that it builds on
are found next to it.

`archive` is the cluster's `wal_archive`: with it, everything after the
backup is restored too, up to `until` (a `datetime` with a time zone, an
ISO 8601 text, or a commit timestamp). If the log ends before that, the
result is as new as possible, and its `reached` is `False`.

`encryption` opens an encrypted backup, and the restored cluster from then
on. `check` verifies the result before this returns.

### BackupInfo

One backup, as its manifest describes it.

- `path: Path`: Its folder.
- `id: str`: Its id, by which others name it.
- `kind: str`: `"full"` or `"incremental"`.
- `created: datetime`: When it was finished.
- `base: str | None`: The id of the backup that an incremental one builds on.
- `last_commit: datetime | None`: The time of the last commit in it: the state that it holds.
- `last_ts: int`: The number of that commit.
- `encrypted: bool`: Whether it is encrypted, as its cluster was.
- `size: int`: The size of its files, in bytes.
- `history: str`: Which cluster it is from. A restored cluster starts a history of its own.
- `log_from: int`: It holds a part of the log. Where that starts, as a position in the whole log, in bytes.
- `log_to: int`: Where that part ends. An archive goes on from there.
- `files: dict[str, dict[str, Any]]`: Its files: for each, the size and the SHA-256 checksum.
- `page_size: int`: The cluster's page size, in bytes.

### RestoreResult

What [`senorita.restore()`](#senoritarestore) made.

- `path: Path`: The new cluster.
- `backups: list[Path]`: The backups it was made from, the full one first.
- `last_commit: datetime | None`: The time of the last commit in it: the state that it holds.
- `last_ts: int`: The number of that commit.
- `reached: bool`: `False`: the log ended before `until`. If something was committed between `last_commit` and then, it is missing.

## Checks, repairs and maintenance

### Finding

One thing that `Cluster.doctor()` looked at.

- `level: str`: `"problem"`, `"warning"`, `"advice"` or `"ok"`.
- `topic: str`: What it is about, such as `"backups"` or `"disk space"`.
- `message: str`: What was found, and what to do about it.

### Problem

Something that [`Cluster.check()`](#clustercheck) found.

- `kind: str`: `"catalog"`, `"tree"`, `"index"`, `"record"`, `"page"` or `"free space"`.
- `where: str`: The collection, index or page.
- `what: str`: What is wrong with it.
- `repairable: bool`: Whether `repair()` can fix it without losing anything.
- `target: tuple[Any, ...]`: For repairing: the database, the collection, and the index or tree.

### RepairReport

What `Cluster.repair()` did.

- `fixed: list[Problem]`: What it repaired.
- `left: list[Problem]`: What is left. If there is anything, restore a backup or salvage.

#### RepairReport.ok

*Property: `bool`.*

Whether nothing is left to repair.

### senorita.salvage

```python
senorita.salvage(
    source: StrPath,
    target: StrPath,
    *,
    encryption: Encryption | str | None = None,
    config: Config | None = None,
) -> SalvageReport
```

Bring everything that can still be read of the damaged cluster in
`source` into a new cluster in `target`. The data and the log in
`source` are not changed; no program may have it open.

`encryption` opens the damaged cluster if it is encrypted, and the new one,
which gets keys of its own. The new cluster gets the settings file of the
damaged one; `config` is used instead while salvaging.

Records whose collection's name is lost go to the database `salvaged`.
Keep the damaged cluster until you have looked at the report.

### SalvageReport

What [`senorita.salvage()`](#senoritasalvage) brought back.

- `path: Path`: The new cluster.
- `records: dict[str, int]`: Records per collection, as `database.collection`.
- `lost: int`: Records whose key was found, but that could not be read.
- `unsure: int`: Records that came back, but may be older than they were, or deleted since: their newest version may have been on a damaged page. `notes` names them.
- `damaged_pages: int`: Pages without any readable copy. What was in them is not in `lost`.
- `log_gaps: int`: Damaged or missing places in the log. One at its very end is in `notes`.
- `notes: list[str]`: Everything else that is not as it was.

### CompactReport

What `Cluster.compact()` did.

- `before: int`: The size of the data file before, in bytes.
- `after: int`: Its size after.
- `moved: int`: How many pages were moved.

## Encryption

[security.md](security.md) says what it protects from, and how to keep the keys.

### Encryption

```python
senorita.Encryption(
    key_provider: str,
    passphrase: str | bytes | Callable[[], str | bytes] | None = None,
    variable: str = 'SENORITA_MASTER_KEY',
    recovery_key: str | None = None,
    cipher: str = 'auto',
)
```

How a cluster is encrypted, and what opens it: its key provider.

* `"keyring"`: the Windows account that runs the program, on this machine.
* `"passphrase"`: a text. Guessing it is made slow, but a short one can
  still be guessed.
* `"env"`: a key in an environment variable. [`senorita.generate_key()`](#senoritagenerate_key) makes one.

`recovery_key` opens the cluster in place of its provider, for example on
a new machine. From then on, the provider given here opens it.

- `key_provider: str`: `"keyring"`, `"passphrase"` or `"env"`.
- `passphrase: str | bytes | Callable[[], str | bytes] | None`: The passphrase, or a function that returns it, so that it need not stay in memory.
- `variable: str`: The environment variable that holds the key of `env`.
- `recovery_key: str | None`: What [`ClusterEncryption.create_recovery_key()`](#clusterencryptioncreate_recovery_key) returned.
- `cipher: str`: The cipher of a new cluster. `"auto"`: AES-256-GCM if the processor has instructions for it, else XChaCha20-Poly1305.

### senorita.generate_key

```python
senorita.generate_key() -> str
```

A random key for the `env` provider, as text.

### ClusterEncryption

The encryption of an open cluster (`cluster.encryption`).

#### ClusterEncryption.enabled

*Property: `bool`.*

Whether the cluster is encrypted.

#### ClusterEncryption.status

```python
status() -> dict[str, Any]
```

`enabled` and, if it is: `cipher`, `key_provider`,
`recovery_key` (whether there is one), `data_key` (its number) and
`rotating` (whether older keys still protect some of the data).

#### ClusterEncryption.create_recovery_key

```python
create_recovery_key() -> str
```

Make a recovery key and return it, this once. It opens the cluster if
its provider cannot any more, so keep it somewhere else, offline. It
replaces an older one.

#### ClusterEncryption.change_provider

```python
change_provider(encryption: Encryption) -> None
```

Open the cluster with another provider, passphrase or key from now on.

The keys themselves stay, so it takes no time, and it does not keep out
someone who has a copy of the files *and* what opened them: after such a
leak, call [`rotate_master_key()`](#clusterencryptionrotate_master_key) with the new provider, and then
[`rotate_data_key()`](#clusterencryptionrotate_data_key).

#### ClusterEncryption.rotate_master_key

```python
rotate_master_key(encryption: Encryption | None = None) -> str | None
```

Replace the key that protects the data keys. Takes no time.

Returns a new recovery key if there was one: the old one no longer
works. `encryption` opens the cluster from now on; without it, what
opened it before does.

#### ClusterEncryption.rotate_data_key

```python
rotate_data_key() -> None
```

Encrypt everything again with a new key. Returns when it is done.

Writes about twice the size of the data. Reads and writes go on
meanwhile. The log from before goes last: a backup that is being made
needs it until its end. If the program ends before it is done, the next
one to open the cluster goes on with it, in the background.

#### ClusterEncryption.enable

```python
enable(encryption: Encryption) -> None
```

Encrypt a cluster that is not encrypted yet. Returns when it is done;
otherwise as [`rotate_data_key()`](#clusterencryptionrotate_data_key).

Copies made before stay readable. So may traces on the disk: an SSD
keeps old blocks until it needs them.

## Logs

### senorita.request_id

A `contextvars.ContextVar` for the id of the request, or job, that is being served:
`senorita.request_id.set(id)`. What Senorita logs meanwhile has it as `request_id`. So has
everything that goes through a [`JsonFormatter`](#jsonformatter).

### JsonFormatter

One JSON object per line, for any logger: `time` (UTC), `level`,
`logger`, `message`, and Senorita's own facts:

```python
handler = logging.StreamHandler()
handler.setFormatter(senorita.JsonFormatter())
logging.getLogger("senorita").addHandler(handler)
```

## Identifiers

### senorita.new_id

```python
senorita.new_id() -> str
```

Return a new id, as records get it that are added without one: 16 letters
and digits, such as `"CotS5hxPSXeng4EH"`.

An id starts with the time at which it was made, and ends at random. So
records sort by age, and nobody can guess the next id.

### senorita.uuid7

```python
senorita.uuid7() -> uuid.UUID
```

Return a new UUIDv7, strictly increasing within this process.

## Warnings

`senorita.open()` gives these where something endangers the data. Each is a `UserWarning`, so
`warnings.filterwarnings()` can silence it, or make an error of it.

### UnencryptedClusterWarning

A new cluster is not encrypted: whoever gets its files can read them.

### NoRecoveryKeyWarning

The cluster opens only for one Windows account on one machine, and has no
recovery key: losing either loses the data.

### CloudSyncWarning

The cluster is in a folder that a cloud service syncs. Syncing a live database
can corrupt it.

## asyncio

`from senorita.asyncio import db` is all that a program needs. The words are the same, with
`await` and `async for`:

```python
from senorita.asyncio import db

@db.products.update
async def sell(product, pieces):
    product.stock -= pieces
    await db.orders.add(product=product.name, pieces=pieces)

async def main():
    await db.products.add(name="Desk lamp", price=35, stock=12)
    await sell("Desk lamp", 2)
    async for product in db.products.where(t"price < 200").sort("-price"):
        print(product.name, product.stock)
```

### senorita.asyncio.db

The same database as `senorita.db`, for `asyncio`: a program can use both. A thread opens it at
its first use, so the event loop goes on meanwhile. (Only `db.name` and `db.cluster` cannot
wait for that. If one of them comes first, it opens the database at once.) `async with db:`
opens it now, and closes it at the end of the block, as the `lifespan` of a web application may
do. It works in several event loops, also one after another.

### senorita.asyncio.open

```python
senorita.asyncio.open(
    folder: StrPath,
    *,
    create: bool = True,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **settings: Any,
) -> Awaitable[AsyncDatabase]
```

Open the database in `folder` for `asyncio`. The arguments are those of
[`senorita.open()`](#senoritaopen).

Use it in an `async with` block, which closes the database at its end, or
await it:

```python
async with senorita.asyncio.open("data") as db:
    await db.products.add(name="Desk lamp", price=35)
```

A program needs one database, as a rule. Then `from senorita.asyncio import db`
is simpler.

### senorita.open_async

```python
senorita.open_async(
    path: StrPath | None = None,
    *,
    create: bool = False,
    config: Config | None = None,
    encryption: Encryption | str | None = None,
    **overrides: Any,
) -> Awaitable[AsyncCluster]
```

Open a cluster for `asyncio`; the arguments are those of [`senorita.open_cluster()`](#senoritaopen_cluster).

Await it, or use it as an async context manager, which closes the cluster
when the block ends:

```python
async with senorita.open_async("./data", create=True) as cluster:
    orders = cluster["shop"]["orders"]
    await orders.insert_one({"total": 42})
```

Opening, which may replay the write-ahead log, runs off the event loop.

### The classes for asyncio

They have the methods of the others, under the same names and with the same arguments and
results:

| Class | In place of |
|---|---|
| `AsyncCluster` | [`Cluster`](#cluster) |
| `AsyncDatabase` | [`Database`](#database) |
| `AsyncCollection` | [`Collection`](#collection) |
| `AsyncSelection` | [`Selection`](#selection) |
| `AsyncGroups` | [`Groups`](#groups) |
| `AsyncCursor` | [`Cursor`](#cursor) |
| `AsyncAggregationCursor` | [`AggregationCursor`](#aggregationcursor) |
| `AsyncTransaction` | [`Transaction`](#transaction) |
| `AsyncClusterEncryption` | [`ClusterEncryption`](#clusterencryption) |

What differs:

- A method that does something is a coroutine: `await products.insert_one({...})`. Those that
  only prepare something are not, and neither are the lines above a function:
  `Cluster.database()`, `Cluster.transaction()`, `Database.collection()`,
  `Database.transaction()`, `Collection.where()`, `Collection.all()`,
  `Collection.sort()`, `Collection.limit()`, `Collection.skip()`, `Collection.only()`,
  `Collection.group()`, `Collection.update()`, `Collection.rule()`, `Collection.find()`,
  `Collection.aggregate()`, `Cursor.sort()`, `Cursor.skip()`, `Cursor.limit()`,
  `Cursor.hint()`, `Cursor.after()`, `Cursor.batch_size()`,
  `AggregationCursor.batch_size()`, `Transaction.database()`.
- It is `async with` in place of `with`, and `async for` in place of `for`.
- `txn = await cluster.transaction()` starts a transaction without `async with`.
- Below `@db.transaction` stands an `async def`, which awaits what it does with the database. A
  transaction does one thing at a time: a task that is started in the function, as
  `asyncio.gather()` does, cannot use the database until the function has returned.
- Below `@db.products.update`, a plain `def` can stand as well, if it only works with its record.
  It runs in a thread, which is faster. It is called with `await`, too.
- A rule, below `@db.products.rule`, is a plain `def`, or an `async def` if it reads other
  records. It can await the database, but nothing else.
- [`AsyncCluster.sync`](#asyncclustersync) is the `Cluster` underneath.

Nothing holds up the event loop: a coroutine does its work in one of the cluster's threads. Only
a small read that finds its records in the cache is done at once, because that takes less time
than it takes to wake a thread. (The tasks that read share half a millisecond. Then all others
have their turn.) If a coroutine is cancelled, it ends once the thread is done: a commit that
has started is completed, and nothing goes on behind the caller's back. (Only
`rotate_data_key()` and `enable()` of its encryption do, in the background.) At most
`max_concurrent_ops` operations are under way at once for each event loop, and others wait their
turn. Several event loops can share a cluster, each in a thread of its own. A cursor and a
transaction stay in the one that they began in.

#### AsyncCluster.sync

*Property: `Cluster`.*

The [`Cluster`](#cluster) underneath, for code that runs in threads, such as
a web framework's plain functions.

## The setup file

The file `senorita.toml` says where the database of a program is, what its collections need,
and any of the settings below. `python -m senorita init` writes one with comments into the
folder in which you are.

```toml
[database]
folder = "data"

[collections.products]
key = "name"
index = ["price", "tags"]

[collections.sessions]
expire = { last_seen = "30m" }

[backup]
folder = "E:/backups"
every = "1d"
```

`senorita.db` looks for it where the environment variable `SENORITA_CONFIG` says, then in the
working directory, then next to the program. `senorita.open(folder)` takes the one in the folder.
An unknown word in the first two sections is an error, and so is a typing mistake in their names.

| In `[database]` | Meaning |
|---|---|
| `folder = "data"` | Where the records are kept. A relative path starts at the folder of the file, and `":memory:"` keeps them in memory, for tests. Without this line, it is `data` |
| `name = "main"` | The name of the database in the folder. Without this line, it is `main` |
| `create = false` | A missing folder is an error. Otherwise it is created |

The environment variables `SENORITA_DATABASE__FOLDER`, `SENORITA_DATABASE__NAME` and
`SENORITA_DATABASE__CREATE` go before the file.

| In `[collections.<name>]` | Meaning |
|---|---|
| `key = "name"` | The field that identifies a record, so that `get("Desk lamp")` goes straight to it. It cannot change later. Without this line, a new collection gives each record an `id` |
| `index = ["price", "tags"]` | Searching and sorting by these fields is fast. A list in the list, as in `[["city", "-age"]]`, is one index on several fields; `-` is for the highest first |
| `unique = ["email"]` | No two records can have the same value there. Any number of them can have none. Searching by it is fast as well |
| `expire = { last_seen = "30m" }` | A record is deleted this long after the date and time in the field |

What is missing is created when the database opens. An index that the file no longer names stays,
because building one again can take long, and `doctor()` mentions it. But records no longer
expire by it, and while it keeps a field unique, a warning says so. The other way round, if
queries keep reading many records to find a few, `doctor()` and the log name the line for
`index` that makes them fast.

With `[backup]`, the database makes [backups](#backups) by itself while the program runs, from
its first start on. The age of the newest one in the folder decides when the next is due, so a
program that is often restarted has them, too. When the program ends while one is being made,
it waits for that. `doctor()` and `health()` say if something is wrong with them. How long they
are kept is one of the [settings](#backup-backup).

## Settings

A setting comes from the first of these that has it:

1. an argument of `senorita.open()` or `senorita.open_cluster()`:
   `senorita.open("data", cache_size="1GiB")`, by the name in the column "In Python";
2. an environment variable: `SENORITA_<SECTION>__<KEY>`, with two underscores between them,
   such as `SENORITA_STORAGE__CACHE_SIZE=1GiB`;
3. the [setup file](#the-setup-file) `senorita.toml`;
4. its default.

Sizes are numbers of bytes, or text such as `"512KB"` or `"16MiB"`. Durations are numbers of
seconds, or text such as `"500ms"`, `"60s"`, `"5m"`, `"1h"`, `"7d"` or `"inf"`. An option that
this version does not know is ignored with a warning.

### Storage: `[storage]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `engine` | `engine` | `"auto"` | `"btree"` keeps the data on disk, `"memory"` in memory. `"auto"`: on disk if the cluster is opened with a path. |
| `page_size` | `page_size` | `"16KiB"` | The page size of a new cluster on disk: a power of two from 4 to 64 KiB. It cannot be changed later. |
| `cache_size` | `cache_size` | `"64MiB"` | How much of the data file is kept in memory. One transaction can touch at most this much. |
| `min_free_space` | `min_free_space` | `"256MiB"` | With less than this much left on the disk, the cluster is read-only until there is room again, so that a checkpoint still fits. 0 switches that off. |
| `scrub_interval` | `scrub_interval` | `"7d"` | Every page is read from the disk once in this many seconds, to find damage before the last good backup is gone. `inf`: never. |

### Durability: `[durability]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `wal_segment_size` | `wal_segment_size` | `"64MiB"` | The size of one file of the log. |
| `checkpoint_wal_size` | `checkpoint_wal_size` | `"1GiB"` | A checkpoint starts once this much was written to the log since the last one. |
| `checkpoint_interval` | `checkpoint_interval` | `"5m"` | A checkpoint also starts this many seconds after the last one, if something was written. The less log there is, the faster a cluster opens after a crash. Reads and commits go on during a checkpoint. |
| `mode` | `durability` | `"group"` | When a commit returns: `"group"` once it is durable (concurrent commits share syncs), `"relaxed"` as soon as it is written, with the log synced in the background every `sync_interval`. Relaxed commits survive a crash of the process; a power loss can lose about the last `sync_interval` of them. |
| `sync_interval` | `sync_interval` | `"100ms"` | Seconds between background syncs of relaxed commits. |

### Transactions: `[transactions]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `max_write_set` | `max_write_set` | `"64MiB"` | How many bytes one transaction may write. More raise `TransactionTooLarge`. |
| `max_txn_duration` | `max_txn_duration` | `"1m"` | Seconds a transaction may stay open: then it expires (`TransactionExpired`) and is rolled back, so it cannot pin old versions for long. |

### Limits: `[limits]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `max_record_size` | `max_record_size` | `"16MiB"` | The size of the biggest record, as it is stored. |
| `max_nesting_depth` | `max_nesting_depth` | `100` | How deeply dicts and lists may be nested in a record. |
| `cursor_idle_timeout` | `cursor_idle_timeout` | `"10m"` | Seconds a cursor may go unread: then it expires (`TransactionExpired`) and stops pinning old versions. A cursor that keeps being read stays open. |
| `max_concurrent_ops` | `max_concurrent_ops` | `1024` | `asyncio`: how many operations of one event loop run, or wait for a thread, at once. More callers wait their turn (backpressure). |
| `query_timeout` | `query_timeout` | `"30s"` | Seconds one operation may run before it is stopped, without counting the time a cursor waits for its reader. Covers every method with a filter or a pipeline except `export_ndjson`; `timeout=` sets it for one call. `inf`: no limit. |
| `sort_memory_limit` | `sort_memory_limit` | `"100MiB"` | Bytes that one sort, `$group`, `distinct` or `$lookup` result may hold in memory, counted as the size of the records or values in storage. |
| `max_in_values` | `max_in_values` | `100000` | Values one `$in`, `$nin` or `$all` may list. |
| `max_regex_length` | `max_regex_length` | `4096` | Longest regular expression, in bytes. |

### Data: `[data]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `naive_datetime` | `naive_datetime` | `"reject"` | What to do with a `datetime` without a timezone: `"reject"` raises `ValidationError`, `"utc"` takes it for UTC. |

### Security: `[security]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `strict_values` | `strict_values` | `true` | Refuse operators such as `{"$gt": 1}` in plain dicts where a value could stand, so outside input cannot become an operator. Code that means them uses `F` or `trusted()`. `False` accepts plain operator dicts. |
| `encryption` | `encryption` | `"auto"` | `"auto"`: a cluster is encrypted if a key provider is set. `"none"`: it never is. A cipher's name: it must be, with that cipher if it is new. |
| `key_provider` | `key_provider` | none | What opens an encrypted cluster: `"keyring"` (this Windows account) or `"env"` (`SENORITA_MASTER_KEY`). `senorita.Encryption` in code offers more, and wins. |

### Backup: `[backup]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `folder` | `backup_folder` | none | A folder, best on another disk, in which the cluster makes backups by itself, while it is open. `senorita.restore()` makes a cluster of one. |
| `every` | `backup_every` | `"1d"` | How often, in seconds, or as text such as `"1d"` or `"6h"`. One is due when the newest one in the folder is older than that, so it does not matter how often the program is restarted. Most of them hold only what changed. |
| `keep` | `backup_keep` | none | How long they stay, in seconds, or as text such as `"30d"`; `inf`: for ever. Without it, all of the last day stay, and the newest one of each of the last 7 days, 4 weeks and 12 months. The newest one always stays, and so does what a backup builds on. |
| `wal_archive` | `wal_archive` | none | A folder, best on another disk, that gets a copy of the log about every half second. With it and a backup, `senorita.restore(until=...)` can go back to any moment. |

### Logs and metrics: `[observability]`

| In `senorita.toml` | In Python | Default | Meaning |
|---|---|---|---|
| `slow_query_threshold` | `slow_query_threshold` | `"100ms"` | Operations that take at least this many seconds are logged (`senorita.slow`). `inf`: none. |
| `redact_literals` | `redact_literals` | `true` | The log of slow operations shows fields and operators, but no values. `False` shows those, too. |

### Config

The settings of a cluster, checked. `Cluster.config` has those of an open
one, and `senorita.open(config=...)` takes them ready-made.

Its fields are the names in the column "In Python".

#### Config.load

```python
Config.load(
    path: StrPath | None = None,
    *,
    env: Mapping[str, str] | None = None,
    **overrides: Any,
) -> Config
```

The settings of the file `path` (a `senorita.toml`), of `env` (such as
`os.environ`) and of `overrides`. The later ones win, and what none of
them has gets its default.

#### Config.with_overrides

```python
with_overrides(**overrides: Any) -> Config
```

A copy with other values for some of the settings. Sizes and durations
may be text, such as `"1GiB"` or `"30s"`.

## Errors

Every error of Senorita is a `SenoritaError`, and is in `senorita` as well as in
`senorita.errors`. `error.code` is a number that never changes, for logs and for answers to
clients. `error.retryable` says that the same call may succeed if it is made again. Messages
name collections, indexes, fields and operators, but never show a value from a record or a
filter, because applications log them. A `DuplicateKeyError` has the value in `error.key`.

| Error | Code | Retryable | When |
|---|---|---|---|
| `SenoritaError` | 1 |  | Base class of every error raised by Senorita. |
| &nbsp;&nbsp;&nbsp;&nbsp;`ConfigurationError` | 10 |  | A setting or an argument cannot be used, or a folder is not what it should be. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`EncryptionKeyError` | 12 |  | The cluster is encrypted, and the key given does not open it, or none was given. Its files may be fine. |
| &nbsp;&nbsp;&nbsp;&nbsp;`InvalidOperation` | 11 |  | The call is not possible now: the cluster is closed, the cursor has started, the transaction is over... |
| &nbsp;&nbsp;&nbsp;&nbsp;`NetworkError` | 20 |  | Reserved for a server mode, with the two below it. Nothing raises it yet. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`OperationTimeout` | 21 | yes | Reserved for a server mode. An operation that takes too long raises `ResourceLimitExceeded`. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`CommitOutcomeUnknown` | 22 |  | Reserved for a server mode: the connection was lost during a commit, so nobody knows whether it happened. |
| &nbsp;&nbsp;&nbsp;&nbsp;`AuthenticationError` | 30 |  | Reserved for a server mode. |
| &nbsp;&nbsp;&nbsp;&nbsp;`PermissionDenied` | 31 |  | Reserved for a server mode. |
| &nbsp;&nbsp;&nbsp;&nbsp;`NotFound` | 40 |  | Something that the call names does not exist, such as an index. Reading from a collection that does not exist is no error: there is nothing in it. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`DatabaseNotFound` | 41 |  | The database to rename does not exist. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`CollectionNotFound` | 42 |  | The collection to rename does not exist, or it was dropped while an index was being created. |
| &nbsp;&nbsp;&nbsp;&nbsp;`AlreadyExistsError` | 44 |  | What the call would create, or the name it would give, exists already. |
| &nbsp;&nbsp;&nbsp;&nbsp;`ValidationError` | 50 |  | The filter, the update, the record or another argument is not valid. |
| &nbsp;&nbsp;&nbsp;&nbsp;`DuplicateKeyError` | 51 |  | Another record has this key, or this value of a unique index. `key` holds it. |
| &nbsp;&nbsp;&nbsp;&nbsp;`TransactionError` | 60 |  | Base class of what stops a transaction. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`WriteConflict` | 61 | yes | Another commit was first to write something that the transaction wrote. Nothing of the transaction was written. Run it again, on the records as they are now: `run_transaction()` does that, and single operations do it by themselves. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`TransactionTooLarge` | 62 |  | The transaction would write more than `max_write_set`. The operation that raised it wrote nothing. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`TransactionExpired` | 63 |  | The transaction was open for longer than `max_txn_duration` and was rolled back, or nobody read the cursor for `cursor_idle_timeout`. |
| &nbsp;&nbsp;&nbsp;&nbsp;`ResourceLimitExceeded` | 70 |  | The operation reached a limit, such as its time, its memory, the size of a record, or what one commit can hold. The message says which. |
| &nbsp;&nbsp;&nbsp;&nbsp;`ClusterLockedError` | 80 |  | The cluster is open already. One process can have it open, once. |
| &nbsp;&nbsp;&nbsp;&nbsp;`ReadOnlyError` | 81 |  | Nothing can be written now, because the disk is full, something stored is damaged, or a sync failed. `cluster.health()` says which. |
| &nbsp;&nbsp;&nbsp;&nbsp;`StorageError` | 90 |  | The files could not be read or written. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`DiskFullError` | 91 |  | The disk is full. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`CorruptionError` | 92 |  | Something stored is damaged. It is never returned as if it were good. |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`IncompatibleFormatError` | 93 |  | The files are of a format that this version does not read: a newer one wrote them, or a build from before 1.0. |

`SenoritaDeprecationWarning` is no error, but a warning:

A name or an argument of Senorita's API that a later release removes.

The message says since which release it is deprecated, in which release
it goes, and what to use instead (`docs/versioning.md`). Python shows
a `DeprecationWarning` when it comes from `__main__`, and in test
runners; to see every one, run with `-W default::DeprecationWarning`.

## senorita.ejson

NDJSON files, and whatever else needs records as JSON, write the types that JSON does not have
as MongoDB does in its Extended JSON: as a dict with one name that begins with `$`, such as
`{"$date": "2026-12-10T10:00:00.000000Z"}`. [format.md](format.md#8-ndjson) lists them. Files of
`mongoexport` can be read as well.

### ejson.dumps

```python
ejson.dumps(record: Mapping[str, Any]) -> str
```

One record as one line of extended JSON (no trailing newline).

### ejson.from_json

```python
ejson.from_json(value: Any) -> Any
```

Convert parsed JSON back into record values.

### ejson.loads

```python
ejson.loads(text: str) -> dict[str, Any]
```

Parse one line of extended JSON into a record.

### ejson.to_json

```python
ejson.to_json(value: Any) -> Any
```

Convert a record value into something `json.dumps` accepts.

## senorita.storage

The interface between the client and a storage engine, for engines of one's own. It is
**provisional**: a minor release can change it ([versioning.md](versioning.md)).

- `CHUNK_BYTES`: The size, in bytes, after which a chunk of entries ends.
- `Check`: Not a write: a key the batch's writes depend on. A commit with `read_ts` fails with `WriteConflict` if the key was written after it, as if the batch wrote the key, but nothing is written.
- `CheckMany`: Many checks of one tree in one operation, for engines that take them together. `WriteBatch.__iter__` makes single ones of it.
- `CreateTree`: An empty tree, if there is none of that number: so that concurrent first writes into it conflict only on their keys. With `read_ts`, the commit fails with `WriteConflict` if the tree was created or dropped after it.
- `Delete`: Delete `key`, if it is there.
- `Documents`: Built-in immutable sequence.
- `DropTree`: Delete a tree with all its keys, if it is there.
- `MemoryEngine`: The trees in memory, as sorted maps. They are gone once it is closed.
- `NotAtOnce`: A read for the thread of an event loop would have to wait, or would take long.
- `Put`: Write `value` under `key`.
- `PutMany`: Many puts of one tree in one operation: each of the `values` under its one of `keys`. `WriteBatch.__iter__` makes single ones of it.
- `Selected`: Built-in immutable sequence.
- `Snapshot`: The database as of commit timestamp `ts`.
- `StorageEngine`: Where a cluster keeps its trees. See the module for what one must promise.
- `TreeId`: The number of a tree: an `int`.
- `WriteBatch`: An ordered list of writes that an engine applies atomically: all or nothing.
- `WriteOp`: What a batch can hold: `Put`, `Delete`, `CreateTree`, `DropTree` or `Check`.
- `documents_from_select`: `Snapshot.documents` made of `select`.
- `select_from_chunk`: `Snapshot.select` made of `chunk` and `get_many`, for a view that has its entries as Python objects: only the matcher runs in the engine.
