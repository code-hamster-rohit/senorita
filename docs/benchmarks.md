# Benchmarks

Where Senorita stands, measured on one machine. Two runs so far: the M2 baseline (2026-12-12), and the M3 re-run after group commit (2026-12-14), which adds concurrent writers. Single-threaded, Senorita does not beat SQLite on anything yet. With several threads writing durably, it does.

- **Harness:** [`benchmarks/bench.py`](../benchmarks/bench.py)
- **Raw results:** [M3, 2026-12-14](../benchmarks/results/2026-12-14-windows11-intel-8cpu.json) and [M2, 2026-12-12](../benchmarks/results/2026-12-12-windows11-intel-8cpu.json)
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
| Dates | 2026-12-12 (M2) and 2026-12-14 (M3, after step 5) |
| OS | Windows 11 (10.0.26300), x86-64 |
| CPU | Intel Family 6 Model 142 Stepping 10 (a laptop-class Core i5/i7 of the 8th generation), 8 logical cores |
| Disk | Local SSD (data in `%TEMP%`, not a cloud-synced folder) |
| Python | CPython 3.15.3 |
| Senorita | 0.0.1 (the M2 branch, then the M3 branch) |
| SQLite | 3.53.4 |
| Data set | 20,000 records of about 300 bytes (`_id`, name, age, city, score, tags, bio) |
| Senorita settings | defaults: 16 KiB pages, 64 MiB cache |
| Runs | 5 per date, each on fresh data |

## M3 re-run (2026-12-14): group commit

### Concurrent durable inserts

Single-record inserts, each its own durable commit, from several threads at once: 500 inserts per row, split between the threads. Senorita's threads share one cluster; SQLite's each have their own connection. Median ops/s over 5 runs, with median p50 and p99 latencies.

| Writers | senorita-btree ops/s | p50 · p99 | sqlite ops/s | p50 · p99 | btree ÷ sqlite |
|---|---|---|---|---|---|
| 1 | 1,893 | 450 µs · 946 µs | 3,193 | 291 µs · 580 µs | 0.59 |
| 2 | 3,409 | 540 µs · 1.2 ms | 2,409 | 289 µs · 837 µs | 1.4 |
| 4 | 4,437 | 833 µs · 1.6 ms | 2,129 | 297 µs · 2.1 ms | 2.1 |
| 8 | 5,046 | 1.3 ms · 4.3 ms | 1,457 | 357 µs · 111 ms | 3.5 |
| 16 | 5,141 | 2.4 ms · 8.7 ms | 442 | 547 µs · 656 ms | 11.6 |

### Every workload, M2 and M3

Median ops/s over 5 runs.

| Workload | btree M2 | btree M3 | memory M2 | memory M3 | sqlite M3 | btree ÷ sqlite (M3) |
|---|---|---|---|---|---|---|
| Bulk insert (1,000 records per transaction) | 11,717 | 23,454 | 52,176 | 46,203 | 103,896 | 0.23 |
| Single insert, durable | 1,890 | 1,893 | 17,908 | 11,307 | 3,193 | 0.59 |
| Point read by `_id` | 7,087 | 7,880 | 10,337 | 8,518 | 49,606 | 0.16 |
| Update by `_id`, durable (`$inc`) | 827 | 866 | 3,394 | 2,862 | 1,940 | 0.45 |
| Indexed equality (about 2,500 matching records) | 10 | 26 | 34 | 28 | 52 | 0.50 |
| Indexed range, sorted, limit 50 | 409 | 799 | 927 | 842 | 4,573 | 0.17 |
| Full scan with a filter (unindexed field) | 3 | 3 | 3 | 3 | 14 | 0.21 |
| Group by (`$group` with `$count` and `$avg`) | 4 | 4 | 4 | 4 | 12 | 0.33 |

### What the M3 numbers say

1. **Group commit scales durable writes with threads; SQLite's fall.** From 1 to 16 writers, Senorita goes from 1,893 to 5,141 inserts/s, while SQLite drops from 3,193 to 442: it lets one writer in at a time, each commit waits for its own `fsync`, and the others sleep on the lock (its p99 reaches 656 ms). At 16 writers Senorita is 11.6× faster, which meets the readme's target for this workload (section 9.4).
2. **The ceiling is above the disk now.** Without the disk, the memory engine tops out near 11,000 inserts/s at any thread count: that is the Python layer's ceiling under the GIL. The engine alone, measured in Rust, commits 7,100 times a second from 16 threads, about four commits per sync. What limits the batch is the work done under the engine's latch, about 55 µs per commit with 16 KiB pages, most of it writing whole page images to the log.
3. **A Windows detail cost half of that.** The first run of this benchmark showed no grouping at all: Windows serializes I/O on one file handle, so each commit's log sync held up the next commit's append. Syncing through a second handle fixed it (16 writers: 2,764 to 5,141 inserts/s).
4. **Queries got faster, single operations a little slower.** Indexed queries run 2–2.6× faster than in M2 (in-place node searches, streaming with early stop). But each operation now runs as a transaction on its own snapshot, so a single read or write costs more Python work: the memory engine shows it, with single inserts down from 17,908 to 11,307 and point reads from 10,337 to 8,518. Moving per-operation work into Rust is meant to win that back.

## M2 baseline (2026-12-12)

### Results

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

### What the M2 numbers said

1. **Durable writes are closest:** 0.4–0.6× SQLite. Both systems wait for `fsync`, which dominates. Senorita's commit record also logs **whole page images**, at least one 16 KiB page (compressed) per commit, more when indexes change. SQLite logs 4 KiB frames, so Senorita writes more bytes per commit. Logging only the changed bytes of each page is the known fix (readme section 8.5).
2. **Reads and queries are 3–11× slower, and the cause is the Python query layer, not the storage engine.** The in-memory engine, which has no disk I/O at all, is nearly as slow as the on-disk one: scans and `$group` run at the same speed on both, and point reads reach 69% of the memory engine's rate. The cost is per-call overhead (about 90 µs per `find_one`, against SQLite's 19 µs) and per-record work: decoding every record into Python objects and running the filter in Python.
3. **Bulk inserts are 10× slower.** Encoding each record and computing its keys happen in Python, record by record.
4. **The limit and sort path works.** A sorted range query with `limit 50` reads only what it returns, on both engines. An earlier version of this step read every match on the btree engine; fixing that took this workload from 22 to 409 ops/s.

## What to speed up next, in order

Taken from the numbers above, following readme section 9.2:

1. **Move per-record work into Rust:** decode records there, evaluate filters on the encoded bytes so non-matching records never become Python objects, and decode only the fields a projection needs. This targets the scan, equality, `$group` and bulk-insert rows.
2. **Cut per-call overhead for simple operations:** a fast path for `find_one({"_id": ...})`, cached query plans, and less Python work per single-operation transaction. This targets point reads, single writes and the Python layer's ceiling for concurrent writers.
3. **Shrink commit records:** log the changed byte ranges of each page instead of whole images. Commits then spend less time under the latch, so group commit batches more of them, and durable inserts and updates get faster.

Of the readme's v1.0 targets (section 9.4), only the one for concurrent durable inserts is met (M3). Measuring the gap was the purpose of the M2 baseline.

## Caveats

- One machine, one operating system. `fsync` costs differ a lot between operating systems, file systems and disks.
- SQLite is mature C code. This comparison measures Senorita's current Python query layer against it on purpose, because that layer is what M3 onwards will replace.
- Concurrent workloads cover inserts only, from threads of one process.
- No comparison yet against LMDB, RocksDB, TinyDB or MongoDB (readme section 9.3).
