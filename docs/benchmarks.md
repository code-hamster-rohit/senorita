# Benchmarks

The first published baseline (milestone M2). It shows where Senorita stands today and what to speed up next. It does **not** show Senorita beating anything yet.

- **Harness:** [`benchmarks/bench.py`](../benchmarks/bench.py)
- **Raw results:** [`benchmarks/results/2026-12-12-windows11-intel-8cpu.json`](../benchmarks/results/2026-12-12-windows11-intel-8cpu.json)
- **Reproduce:** `python benchmarks/bench.py --repeat 5 --json results.json`

## Systems compared

| System | What it is | Durability |
|---|---|---|
| `senorita-btree` | Senorita's on-disk engine (Rust storage, Python query layer) | `fsync` on every commit (WAL, group commit) |
| `senorita-memory` | Senorita's in-memory engine: the Python query layer with no disk I/O | none (memory only) |
| `sqlite` | Python's built-in `sqlite3`. Records are JSON text; secondary indexes are expression indexes on `json_extract(...)` | `journal_mode=WAL`, `synchronous=FULL`: `fsync` on every commit |

`senorita-btree` and `sqlite` use the **same durability**: every acknowledged commit is synced to disk. The `senorita-memory` column isolates the cost of Senorita's Python query layer.

## Environment

| | |
|---|---|
| Date | 2026-12-12 |
| OS | Windows 11 (10.0.26300), x86-64 |
| CPU | Intel Family 6 Model 142 Stepping 10 (a laptop-class Core i5/i7 of the 8th generation), 8 logical cores |
| Disk | Local SSD (data in `%TEMP%`, not a cloud-synced folder) |
| Python | CPython 3.15.3 |
| Senorita | 0.0.1 (M2 branch) |
| SQLite | 3.53.4 |
| Data set | 20,000 records of about 300 bytes (`_id`, name, age, city, score, tags, bio) |
| Senorita settings | defaults: 16 KiB pages, 64 MiB cache |
| Runs | 5, each on fresh data |

## Results

Median throughput over 5 runs, with the [min–max] across runs and the median p50 latency. Higher ops/s is better.

| Workload | senorita-btree ops/s | senorita-memory ops/s | sqlite ops/s | btree ÷ sqlite |
|---|---|---|---|---|
| Bulk insert (1,000 records per transaction) | 11,717 [10,565–11,834] · p50 84 ms | 52,176 [51,540–52,396] · p50 19 ms | 119,462 [97,398–119,927] · p50 7.2 ms | 0.10 |
| Single insert, durable (one commit each) | 1,890 [1,730–1,913] · p50 493 µs | 17,908 · p50 53 µs | 3,195 [3,165–3,199] · p50 291 µs | 0.59 |
| Point read by `_id` | 7,087 [7,026–7,106] · p50 130 µs | 10,337 · p50 89 µs | 52,562 [51,416–53,588] · p50 19 µs | 0.13 |
| Update by `_id`, durable (`$inc`) | 827 [729–892] · p50 1.1 ms | 3,394 · p50 272 µs | 2,012 [1,602–2,038] · p50 397 µs | 0.41 |
| Indexed equality (about 2,500 matching records) | 10 · p50 100 ms | 34 · p50 30 ms | 60 · p50 16 ms | 0.17 |
| Indexed range, sorted, limit 50 | 409 [408–412] · p50 2.4 ms | 927 · p50 1.0 ms | 4,630 [4,344–4,705] · p50 203 µs | 0.09 |
| Full scan with a filter (unindexed field) | 3 · p50 342 ms | 3 · p50 340 ms | 15 · p50 59 ms | 0.19 |
| Group by (`$group` with `$count` and `$avg`) | 4 · p50 248 ms | 4 · p50 242 ms | 14 · p50 72 ms | 0.29 |

Read the last column as "Senorita does this many times as much work per second as SQLite": 0.5 means half as fast.

## What the numbers say

1. **Durable writes are closest:** 0.4–0.6× SQLite. Both systems wait for `fsync`, which dominates. Senorita's commit record also logs **whole page images**, at least one 16 KiB page (compressed) per commit, more when indexes change. SQLite logs 4 KiB frames, so Senorita writes more bytes per commit. Logging only the changed bytes of each page is the known fix (readme section 8.5).
2. **Reads and queries are 3–11× slower, and the cause is the Python query layer, not the storage engine.** The in-memory engine, which has no disk I/O at all, is nearly as slow as the on-disk one: scans and `$group` run at the same speed on both, and point reads reach 69% of the memory engine's rate. The cost is per-call overhead (about 90 µs per `find_one`, against SQLite's 19 µs) and per-record work: decoding every record into Python objects and running the filter in Python.
3. **Bulk inserts are 10× slower.** Encoding each record and computing its keys happen in Python, record by record.
4. **The limit and sort path works.** A sorted range query with `limit 50` reads only what it returns, on both engines. An earlier version of this step read every match on the btree engine; fixing that took this workload from 22 to 409 ops/s.

## What to speed up next, in order

Taken from the numbers above, following readme section 9.2:

1. **Move per-record work into Rust:** decode records there, evaluate filters on the encoded bytes so non-matching records never become Python objects, and decode only the fields a projection needs. This targets the scan, equality, `$group` and bulk-insert rows.
2. **Cut per-call overhead for simple reads:** a fast path for `find_one({"_id": ...})` and cached query plans.
3. **Shrink commit records:** log the changed byte ranges of each page instead of whole images. This targets durable inserts and updates.

The readme's v1.0 targets (section 9.4) are **not met yet**. Measuring the gap was the purpose of this baseline.

## Caveats

- One machine, one operating system. `fsync` costs differ a lot between operating systems, file systems and disks.
- SQLite is mature C code. This comparison measures Senorita's current Python query layer against it on purpose, because that layer is what M3 onwards will replace.
- Single-threaded workloads only. Concurrent writers, where group commit matters, come with M3 transactions.
- No comparison yet against LMDB, RocksDB, TinyDB or MongoDB (readme section 9.3).
