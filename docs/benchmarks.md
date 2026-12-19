# Benchmarks

Where Senorita stands, measured on one machine. Three runs so far: the M2 baseline (2026-12-12), the M3 re-run after group commit (2026-12-14), which adds concurrent writers, and a run for the async API (2026-12-15). Single-threaded, Senorita does not beat SQLite on anything yet. With several threads writing durably, it does.

- **Harness:** [`benchmarks/bench.py`](../benchmarks/bench.py)
- **Raw results:** [M3 async API, 2026-12-15](../benchmarks/results/2026-12-15-windows11-intel-8cpu.json), [M3, 2026-12-14](../benchmarks/results/2026-12-14-windows11-intel-8cpu.json) and [M2, 2026-12-12](../benchmarks/results/2026-12-12-windows11-intel-8cpu.json)
- **Reproduce:** `python benchmarks/bench.py --repeat 5 --json results.json`

## Systems compared

| System | What it is | Durability |
|---|---|---|
| `senorita-btree` | Senorita's on-disk engine (Rust storage, Python query layer) | Every commit durable when it returns; concurrent commits share one `fsync` (group commit, M3) |
| `senorita-btree-relaxed` | The same engine with `durability="relaxed"` (M3 run only) | Commits return once written; the log is synced every 100 ms |
| `senorita-memory` | Senorita's in-memory engine: the Python query layer with no disk I/O | none (memory only) |
| `sqlite` | Python's built-in `sqlite3`. Records are JSON text; secondary indexes are expression indexes on `json_extract(...)` | `journal_mode=WAL`, `synchronous=FULL`: `fsync` on every commit |
| `sqlite-normal` | The same with `synchronous=NORMAL` (M3 run only) | In WAL mode, `fsync` only at checkpoints: commits survive a process crash, not a power loss |

`senorita-btree` and `sqlite` use the **same durability**: every acknowledged commit is synced to disk. `senorita-btree-relaxed` and `sqlite-normal` make the same trade as each other: a crash of the process loses nothing, a power loss may lose recent commits. The `senorita-memory` column isolates the cost of Senorita's Python query layer.

## Environment

| | |
|---|---|
| Dates | 2026-12-12 (M2), 2026-12-14 (M3, after step 5) and 2026-12-15 (M3, the async API) |
| OS | Windows 11 (10.0.26300), x86-64 |
| CPU | Intel Family 6 Model 142 Stepping 10 (a laptop-class Core i5/i7 of the 8th generation), 8 logical cores |
| Disk | Local SSD (data in `%TEMP%`, not a cloud-synced folder) |
| Python | CPython 3.15.3 |
| Senorita | 0.0.1 (the M2 branch, then the M3 branch) |
| SQLite | 3.53.4 |
| Data set | 20,000 records of about 300 bytes (`_id`, name, age, city, score, tags, bio) |
| Senorita settings | defaults: 16 KiB pages, 64 MiB cache |
| Runs | 5 per date, each on fresh data |

## M3 re-run (2026-12-14): group commit and relaxed durability

Two more systems join this run: `senorita-btree-relaxed`, the btree engine with `durability="relaxed"` (commits return once written; the log is synced every 100 ms, so a crash of the process loses nothing and a power loss about the last 100 ms), and `sqlite-normal`, SQLite in WAL mode with `synchronous=NORMAL` (commits survive a process crash, not a power loss: the same trade).

### Concurrent durable inserts

Single-record inserts, each its own commit, from several threads at once: 500 inserts per row, split between the threads. Senorita's threads share one cluster; SQLite's each have their own connection. Median ops/s over 5 runs, with median p50 and p99 latencies.

| Writers | senorita-btree ops/s | p50 · p99 | sqlite ops/s | p50 · p99 | btree ÷ sqlite |
|---|---|---|---|---|---|
| 1 | 2,044 | 448 µs · 876 µs | 3,204 | 289 µs · 564 µs | 0.64 |
| 2 | 3,471 | 533 µs · 973 µs | 2,583 | 288 µs · 1.1 ms | 1.3 |
| 4 | 4,430 | 792 µs · 1.7 ms | 2,058 | 292 µs · 1.7 ms | 2.2 |
| 8 | 5,038 | 1.3 ms · 6.9 ms | 1,390 | 347 µs · 113 ms | 3.6 |
| 16 | 5,368 | 2.3 ms · 6.8 ms | 546 | 476 µs · 439 ms | 9.8 |

The same in relaxed mode, against SQLite with `synchronous=NORMAL`:

| Writers | senorita-btree-relaxed ops/s | p50 · p99 | sqlite-normal ops/s | p50 · p99 | relaxed ÷ normal |
|---|---|---|---|---|---|
| 1 | 6,056 | 150 µs · 327 µs | 23,713 | 39 µs · 78 µs | 0.26 |
| 2 | 5,458 | 315 µs · 986 µs | 10,360 | 37 µs · 1.7 ms | 0.53 |
| 4 | 5,239 | 732 µs · 2.2 ms | 7,634 | 38 µs · 562 µs | 0.69 |
| 8 | 5,266 | 1.3 ms · 5.0 ms | 3,323 | 51 µs · 43 ms | 1.6 |
| 16 | 5,237 | 2.6 ms · 10 ms | 645 | 83 µs · 332 ms | 8.1 |

### Every workload

Median ops/s over 5 runs; the first column is the M2 baseline, the others are this run.

| Workload | btree (M2) | btree | btree relaxed | memory | sqlite | sqlite NORMAL | btree ÷ sqlite |
|---|---|---|---|---|---|---|---|
| Bulk insert (1,000 records per transaction) | 11,717 | 23,946 | 25,706 | 45,942 | 117,167 | 132,446 | 0.20 |
| Single insert (one commit each) | 1,890 | 2,044 | 6,056 | 11,530 | 3,204 | 23,713 | 0.64 |
| Point read by `_id` | 7,087 | 8,153 | 8,194 | 8,142 | 51,152 | 50,005 | 0.16 |
| Update by `_id` (`$inc`, one commit each) | 827 | 944 | 1,682 | 2,815 | 2,114 | 5,046 | 0.45 |
| Indexed equality (about 2,500 matching records) | 10 | 26 | 27 | 28 | 52 | 53 | 0.50 |
| Indexed range, sorted, limit 50 | 409 | 776 | 790 | 842 | 4,686 | 4,693 | 0.17 |
| Full scan with a filter (unindexed field) | 3 | 3 | 3 | 3 | 14 | 15 | 0.21 |
| Group by (`$group` with `$count` and `$avg`) | 4 | 4 | 4 | 4 | 12 | 12 | 0.33 |

### What the M3 numbers say

1. **Group commit scales durable writes with threads; SQLite's fall.** From 1 to 16 writers, Senorita goes from 2,044 to 5,368 inserts/s, while SQLite drops from 3,204 to 546: it lets one writer in at a time, each commit waits for its own `fsync`, and the others sleep on the lock (its p99 reaches 439 ms). At 16 writers Senorita is 9.8× faster, which meets the readme's target for this workload (section 9.4).
2. **Relaxed mode triples a single thread's writes:** 6,056 inserts/s and 1,682 updates/s, against 2,044 and 944 when every commit waits for its sync. SQLite with `synchronous=NORMAL` is still 3.9× faster single-threaded, so the gap there is per-insert work, not the disk. From 8 writers on, both Senorita modes are ahead of `sqlite-normal`, whose writers queue on its lock.
3. **The ceiling is above the disk now.** From 8 writers on, both modes run at about the same 5,000–5,400 inserts/s, so syncs no longer limit them. Without the disk, the memory engine tops out near 11,000 inserts/s at any thread count: that is the Python layer's ceiling under the GIL. The engine alone, measured in Rust, commits 7,100 times a second from 16 threads. What limits it is the work done under the engine's latch, about 55 µs per commit with 16 KiB pages, most of it writing whole page images to the log.
4. **A Windows detail cost half of that.** The first run of this benchmark showed no grouping at all, and 16 writers managed only 2,764 inserts/s: Windows serializes I/O on one file handle, so each commit's log sync held up the next commit's append. Syncing through a second handle fixed it.
5. **Queries got faster, single operations a little slower.** Indexed queries run 2–2.6× faster than in M2 (in-place node searches, streaming with early stop). But each operation now runs as a transaction on its own snapshot, so a single read or write costs more Python work: the memory engine shows it, with single inserts down from 17,908 to 11,530 and point reads from 10,337 to 8,142. Moving per-operation work into Rust is meant to win that back.

## The async API (2026-12-15)

The same workloads through `senorita.open_async`, the way a FastAPI app would use Senorita: on a fresh cluster loaded and indexed like the sync one, each operation awaited in turn in a running event loop, and durable inserts from 4, 16 and 64 tasks of one event loop at once. Every operation runs in the cluster's thread pool (12 threads on this machine). This run measured the sync workloads again, and the async rows below are compared with those. Median ops/s over 5 runs, with median p50 latencies.

### One caller

| Workload | btree | btree, async | btree relaxed | relaxed, async | memory | memory, async |
|---|---|---|---|---|---|---|
| Single insert (one commit each) | 2,072 · 450 µs | 1,416 · 644 µs | 6,108 · 152 µs | 2,942 · 312 µs | 11,605 · 82 µs | 4,009 · 238 µs |
| Point read by `_id` | 8,081 · 111 µs | 3,273 · 278 µs | 8,257 · 113 µs | 3,221 · 281 µs | 8,664 · 106 µs | 3,397 · 274 µs |
| Update by `_id` (`$inc`, one commit each) | 923 · 987 µs | 663 · 1.4 ms | 1,660 · 522 µs | 1,277 · 704 µs | 2,843 · 321 µs | 1,847 · 494 µs |

### Concurrent durable inserts

About 500 single-record inserts per row (496 with 16 writers, 448 with 64), each its own commit, split evenly between the writers.

| Writers | btree, threads | btree, tasks | relaxed, threads | relaxed, tasks | memory, threads | memory, tasks | sqlite, threads |
|---|---|---|---|---|---|---|---|
| 4 | 4,309 | 2,848 | 5,246 | 3,409 | 11,268 | 4,162 | 2,013 |
| 16 | 5,356 | 3,200 | 5,210 | 3,874 | 10,240 | 4,883 | 546 |
| 64 | | 3,775 | | 4,137 | | 5,934 | |

### What the async numbers say

1. **Each operation pays for a thread hop:** about 0.17 ms at the median on this machine. A point read takes 111 µs through the sync API and 278 µs through the async one, nearly the same on all three systems, so the difference is the hop, not the engine. Cheap operations feel it most: point reads run at 40% of the sync rate, durable inserts at 68%.
2. **Group commit works through the async API.** Durable inserts rise from 1,416/s for one caller to 3,775/s with 64 tasks. With 16 writers, the async API does 3,200/s, 5.9× SQLite's 546 with 16 threads.
3. **The event loop sets a ceiling.** Without a disk, the memory engine tops out near 5,900 inserts/s through the async API, against about 11,000 from threads. Each operation adds work for the event loop's thread and for the GIL (scheduling, futures, wake-ups), and that work is serial. Durable inserts from 64 tasks reach 70% of what 16 threads do.
4. **What comes next:** the faster path in readme section 8.8, where the engine's work is awaited directly as Rust futures with no Python thread hop, moves into M6, the speed milestone. The free-threaded build was not measured.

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
4. **Take the thread hop out of the async API** (readme section 8.8's faster path): about 0.17 ms per operation today, and a ceiling near 5,900 operations/s from one event loop.

M6 did most of this, and measured each step ([M6 design](design/m6-speed.md)): records, keys and filters in Rust, the `_id` fast paths, the plan cache, smaller commit records, and an async path without executor layers. Two things are left: decoding only the fields a projection needs, and the thread hop itself, which the async API still makes for every call, at a lower cost. The numbers on this page are from before M6; they are measured again after v1.0.

Of the readme's v1.0 targets (section 9.4), only the one for concurrent durable inserts is met (M3). Measuring the gap was the purpose of the M2 baseline.

## Caveats

- One machine, one operating system. `fsync` costs differ a lot between operating systems, file systems and disks.
- SQLite is mature C code. This comparison measures Senorita's current Python query layer against it on purpose, because that layer is what M3 onwards will replace.
- Concurrent workloads cover inserts only, from threads or tasks of one process.
- In the 2026-12-15 run, a durable bulk-insert commit in three of the five `senorita-btree` runs waited about 0.45 s for its `fsync` (the p99), which halved those runs' throughput. Relaxed mode, which doesn't wait for syncs, showed no such stall, and the code path is the one measured on 2026-12-14. Use the 2026-12-14 figures for bulk inserts.
- No comparison yet against LMDB, RocksDB, TinyDB or MongoDB (readme section 9.3).
