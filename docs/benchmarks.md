# Benchmarks

How fast Senorita 1.0 is, next to SQLite, LMDB, MongoDB and TinyDB. Measured on one laptop on 2026-12-26, with 20,000 records of about 300 bytes. Each number is the median of five runs.

- **Writes:** with every write on the disk, 4,040 records a second, one after the other, and 10,200 from 16 threads: 18 times as many as SQLite, and almost three times as many as MongoDB. 1,000 records in one call take 3.4 ms.
- **Reads by key:** 99,000 a second, twice as many as SQLite. LMDB, which only stores bytes under keys, reads 18% more.
- **Queries:** filters, sorts and groups run in the engine, on the stored bytes. They are 1.3 to 8.8 times as fast as with SQLite, and 1.4 to 4.7 times as fast as with MongoDB.
- **Others are faster** at creating indexes (SQLite) and at reading single records (LMDB).

## Every write on the disk

An operation returns once its change is synced to the disk, so that a power loss cannot undo it. This is the default of Senorita, `synchronous=FULL` in SQLite, the default of LMDB, and `j=True` in MongoDB. The best number of each row is bold.

| Operations per second | Senorita | SQLite | LMDB | MongoDB |
|---|---:|---:|---:|---:|
| Insert records, 1,000 in one call (records) | **284,000** | 123,000 | 129,000 | 122,000 |
| Insert one record | **4,040** | 3,160 | 1,540 | 1,290 |
| Insert one record, from 4 threads at once | **7,740** | 2,370 | 1,180 | 3,520 |
| Insert one record, from 16 threads at once | **10,200** | 576 | 1,210 | 3,520 |
| Update a record: add 1 to a field | **3,240** | 1,980 | 829 | 1,120 |
| Delete a record | **3,770** | 2,060 | 780 | 1,240 |
| Create two indexes (records) | 253,000 | **323,000** | 126,000 | 171,000 |
| Read a record by its key | 99,000 | 48,400 | **117,000** | 2,390 |
| 8 threads: half reads, half updates (YCSB A) | **12,400** | 3,590 | 1,370 | 3,320 |
| 8 threads: 95% reads, 5% updates (YCSB B) | **45,500** | 17,600 | 12,800 | 3,820 |
| 8 threads: only reads (YCSB C) | **91,000** | 17,800 | 65,300 | 3,840 |
| 8 threads: half reads, half read-change-write (YCSB F) | **8,070** | 3,570 | 1,430 | 2,130 |
| Find 2,500 records through an index | **173** | 52 | 67 | 92 |
| The first 50 of a range, in the order of an index | **5,960** | 4,590 | 3,860 | 1,280 |
| Filter all records by a field without an index | **53** | 14 | 10 | 35 |
| The first 20 in the order of a field without an index | **114** | 33 | 11 | 84 |
| Group all records, with a count and an average | **110** | 12 | 10 | 77 |

- **From several threads,** the writes of Senorita and MongoDB share their syncs. SQLite and LMDB let one writer in at a time, so more threads are no help, or even slow them down.
- **MongoDB is a server.** Each call goes through pymongo and a socket to another process, and its answer comes back the same way, which takes about 0.4 ms here. This makes its rows for single records low, whatever the server itself needs. Where a call takes several milliseconds, as for 2,500 records, a filter, a sort or a group, the way counts for little.
- **LMDB** stores bytes under keys. Records, indexes, filters, sorts and groups are made in Python here, as a program that uses LMDB would do it.

This is how long one operation takes: half of them at most the first number, and all but one in a hundred at most the second.

| | Senorita | SQLite | LMDB | MongoDB |
|---|---:|---:|---:|---:|
| Insert one record | 220 µs · 486 µs | 295 µs · 557 µs | 606 µs · 1.2 ms | 707 µs · 1.4 ms |
| Insert one record, from 16 threads at once | 1.4 ms · 4.6 ms | 359 µs · 422 ms | 13.0 ms · 14.4 ms | 3.6 ms · 19.3 ms |
| Update a record: add 1 to a field | 265 µs · 613 µs | 401 µs · 896 µs | 1.1 ms · 1.9 ms | 826 µs · 1.6 ms |
| Read a record by its key | 9 µs · 23 µs | 20 µs · 47 µs | 8 µs · 16 µs | 389 µs · 794 µs |
| 8 threads: half reads, half updates (YCSB A) | 403 µs · 3.6 ms | 86 µs · 849 µs | 99 µs · 13.8 ms | 2.2 ms · 5.4 ms |
| 8 threads: 95% reads, 5% updates (YCSB B) | 12 µs · 4.0 ms | 22 µs · 653 µs | 11 µs · 12.2 ms | 1.9 ms · 5.2 ms |

With several threads, SQLite's writers look quick here, and still get less done. They wait for each other seldom, but then for long: less than one operation in a hundred takes most of the time.

## If the last moment can be lost

With `durability="relaxed"`, a write returns before it is synced, which happens every 100 ms. If the program crashes, nothing is lost, and if the power fails, about the last 100 ms. MongoDB does the same with `j=False`. SQLite makes a similar trade with `synchronous=NORMAL`, where a power loss can undo what came after the last checkpoint.

| Operations per second | Senorita | SQLite | MongoDB |
|---|---:|---:|---:|
| Insert records, 1,000 in one call (records) | **482,000** | 134,000 | 141,000 |
| Insert one record | 22,300 | **22,900** | 2,500 |
| Insert one record, from 4 threads at once | **14,400** | 7,250 | 4,560 |
| Insert one record, from 16 threads at once | **13,600** | 646 | 4,140 |
| Update a record: add 1 to a field | **11,300** | 4,910 | 2,130 |
| Delete a record | **15,400** | 7,320 | 2,360 |
| Create two indexes (records) | 299,000 | **330,000** | 171,000 |
| Read a record by its key | **98,600** | 48,100 | 2,370 |
| 8 threads: half reads, half updates (YCSB A) | **15,600** | 10,400 | 3,910 |
| 8 threads: 95% reads, 5% updates (YCSB B) | **55,900** | 32,400 | 3,950 |
| 8 threads: only reads (YCSB C) | **91,700** | 17,800 | 3,880 |
| 8 threads: half reads, half read-change-write (YCSB F) | **9,350** | 9,230 | 2,370 |
| Find 2,500 records through an index | **166** | 54 | 78 |
| The first 50 of a range, in the order of an index | **5,750** | 4,640 | 1,300 |
| Filter all records by a field without an index | **54** | 14 | 36 |
| The first 20 in the order of a field without an index | **113** | 33 | 84 |
| Group all records, with a count and an average | **110** | 13 | 78 |

## With asyncio

The same calls with `await`, one after the other in one event loop: how many a second, and how long half of them take at most.

| | `asyncio` | Without |
|---|---:|---:|
| Read a record by its key | 65,700 · 14 µs | 99,000 · 9 µs |
| Insert one record | 2,390 · 391 µs | 4,040 · 220 µs |
| Update a record: add 1 to a field | 1,940 · 480 µs | 3,240 · 265 µs |

A small read whose records are in the cache is done at once, on the thread of the event loop. A write waits for the disk, so it runs in another thread, and handing it over and back costs about 0.17 ms.

When many tasks of one event loop insert single records at the same time, as in a web application, their writes share syncs. Records a second:

| Tasks at once | 1 | 4 | 16 | 64 |
|---|---:|---:|---:|---:|
| Every write on the disk | 2,390 | 5,470 | 7,690 | 8,970 |
| The last 100 ms can be lost | 5,390 | 7,840 | 9,710 | 11,300 |

## What encryption costs

Every page and every log record encrypted with AES-256-GCM, on a processor with instructions for it, as nearly all have:

| Operations per second | Not encrypted | Encrypted |
|---|---:|---:|
| Insert records, 1,000 in one call (records) | 284,000 | 255,000 |
| Insert one record | 4,040 | 3,950 |
| Insert one record, from 16 threads at once | 10,200 | 10,800 |
| Update a record: add 1 to a field | 3,240 | 3,170 |
| Read a record by its key | 99,000 | 95,700 |
| Filter all records by a field without an index | 53 | 55 |
| Read a record by its key, its page not in the cache | 41,400 | 28,700 |
| Count all records, their pages not in the cache | 113 | 56 |

What is in the cache is decrypted already, so reads and queries cost nothing extra. The inserts of 1,000 records take 12% longer, single writes 2 to 3%. The last two rows are the worst case: the cache holds almost nothing, so each read by key has to decrypt a page of 16 KiB, which takes about 11 µs. The files were in the memory of Windows here. If a page comes from the disk, that takes much longer than decrypting it.

## What else programs do

Without a comparison, because the others do most of these differently or not at all. Every write on the disk:

| Operations per second | Senorita |
|---|---:|
| Two fields of every record (records) | 1,240,000 |
| The different values of a field (records) | 2,610,000 |
| Count with a regular expression (records) | 3,180,000 |
| All records, in the order of a field without an index (records) | 493,000 |
| Count through an index | 5,700 |
| Transactions of 100 updates each (updates) | 14,000 |
| Update many records in one call (records) | 74,600 |
| Delete many records in one call (records) | 57,100 |
| Export as JSON, and import again (records) | 67,800 |
| `people.get(5)` | 101,000 |
| `people.get(t"_id == {n}")` | 78,000 |
| A loop over `people.where(t"age >= {n}").sort("age").limit(50)` | 4,770 |
| `people.where(_id=5).update(t"age += 1")` | 2,490 |
| A function below `@people.update` that changes a record | 2,590 |

## TinyDB

TinyDB keeps everything in one JSON file. Every write writes the whole file again, without a sync, and every read reads all of it. The exception is a query that it has answered since the last write: it remembers the answers, which puts it ahead in one row. It has no indexes, and only one thread may use it.

| Operations per second | Senorita | TinyDB |
|---|---:|---:|
| Insert records, 1,000 in one call (records) | **284,000** | 17,200 |
| Insert one record | **4,040** | 8.9 |
| Update a record: add 1 to a field | **3,240** | 8.8 |
| Delete a record | **3,770** | 8.8 |
| Read a record by its key | **99,000** | 19 |
| Find 2,500 records through an index | 173 | **188** |
| The first 50 of a range, in the order of an index | **5,960** | 10 |
| Filter all records by a field without an index | **53** | 9.4 |
| The first 20 in the order of a field without an index | **114** | 8.5 |
| Group all records, with a count and an average | **110** | 8.3 |

## How it was measured

| | |
|---|---|
| Machine | A laptop: Intel Core processor of the 8th generation, 4 cores with 8 threads, 8 GB of memory, an SSD |
| System | Windows 11 (10.0.26300), CPython 3.15.3 |
| Senorita | 1.0.0, a wheel with profile-guided optimisation, built as those of a release are. Default settings: pages of 16 KiB, a cache of 64 MiB |
| SQLite | 3.53.4, the `sqlite3` module of Python, in WAL mode, otherwise with default settings. Records are JSON text, and the indexes are on `json_extract(...)` |
| LMDB | 0.9.36, with the `lmdb` package 3.0.0. Records are JSON, and each index is a tree that every write keeps up to date |
| MongoDB | 9.0.9 on the same machine, with pymongo 4.20.3 and a cache of 256 MiB, the least that it takes |
| TinyDB | 4.9.0 |

- **The same work for all.** Each system gets the same records and the same calls in the same order, on fresh data. MongoDB's server only runs while it is measured. Each run begins with another system.
- **The results are what a Python program gets:** dicts, not bytes or rows.
- **The mixed rows** are workloads of [YCSB](https://github.com/brianfrankcooper/YCSB): each thread takes some records much more often than others.
- **The spread:** for half of all numbers, the fastest and the slowest of the five runs are less than 6% apart.

What these numbers do not say:

- It is one machine. How long a sync takes differs a lot between disks, and it decides most of the numbers for single writes.
- All data fits into memory. For data larger than the cache, only the last rows of the table about encryption say something.
- Eight threads read no more than one, because only one thread at a time runs Python code. The free-threaded build of Python was not measured.

The [harness](../benchmarks/bench.py) runs it all, and prints a table. LMDB, TinyDB and MongoDB are optional:

```powershell
pip install lmdb tinydb pymongo
python benchmarks/bench.py --repeat 5 --rest 3 --others --mongod C:\mongodb\bin\mongod.exe --json results.json
```

The raw results are [here](../benchmarks/results/2026-12-26-windows11-intel-8cpu.json).

## How it got here

The same workloads on the same machine, with every write on the disk. M2 was the first milestone with queries, M3 the one with transactions and shared syncs.

| Operations per second | M2, 2026-12-12 | M3, 2026-12-14 | 1.0 |
|---|---:|---:|---:|
| Insert records, 1,000 in one call (records) | 11,700 | 23,900 | **284,000** |
| Insert one record | 1,890 | 2,040 | **4,040** |
| Insert one record, from 16 threads at once |  | 5,370 | **10,200** |
| Update a record: add 1 to a field | 827 | 944 | **3,240** |
| Read a record by its key | 7,090 | 8,150 | **99,000** |
| Read a record by its key, with `asyncio` |  | 3,270 | **65,700** |
| Find 2,500 records through an index | 10 | 26 | **173** |
| The first 50 of a range, in the order of an index | 409 | 776 | **5,960** |
| Filter all records by a field without an index | 3 | 3 | **53** |
| Group all records, with a count and an average | 4 | 4 | **110** |

M6 moved records, keys and filters into Rust and made the log smaller ([M6 design](design/m6-speed.md)). Groups, sorts, lists, index entries and small reads with `asyncio` followed right before 1.0 ([M7 design](design/m7-v1.md#step-10-benchmarks)). The raw results of [M2](../benchmarks/results/2026-12-12-windows11-intel-8cpu.json) and of M3 ([threads](../benchmarks/results/2026-12-14-windows11-intel-8cpu.json), [asyncio](../benchmarks/results/2026-12-15-windows11-intel-8cpu.json)) are still there.
