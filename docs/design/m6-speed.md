# M6 design: speed

**Status:** built and tested (2026-12-20). Written as a design on 2026-12-18 from the code at the end of M5 (1a356a7); each step says what it measured, and step 7 what the soak test found.

Read this with plan sections 8.8, 9 and 10.1.

## 1. Where the time goes

A `find_one({"_id": ...})` on the btree engine takes 108 µs on the benchmark machine (2026-12-18). The storage engine's part of it is 4 µs. The rest is Python:

| Share | What |
|---|---|
| ~20% | Decoding the record (`codec._decode`) |
| ~14% | Encoding the `_id`, three times per call (`keys.encode_key`, with `Decimal` for numbers) |
| ~40% | Making a plan and a cursor for this one call |
| ~10% | Compiling the filter |

The in-memory engine is just as slow, so the M2 finding still holds: the Python layer is the cost, not storage. Reads and queries run at 0.09–0.3× SQLite, durable writes from many threads already well above it (plan 9.4).

### The machine that matters

The target is a Windows server with a 12th or 13th generation Intel Core i5 or i7: hybrid performance and efficiency cores, AVX2 but no AVX-512, so the x86-64-v3 level. It serves web applications to a few hundred users, at most about 250 at once at peak. At that load the durable writes of group commit cost nothing a user notices; what can hurt is a query that scans a whole collection, or returns a large result. Speed leads the trade-offs since 2026-12-18, so the steps below come in the order of what they give: first what every operation gains, then the query path, then async, then the log.

The timings in this document come from the development machine, an 8th generation Core i5 laptop. The server is faster, but the before and after ratios hold.

## 2. Goals and exit criteria

1. **The work per record runs in Rust:** encoding and decoding records and keys, byte for byte in today's formats.
2. **Simple operations skip the machinery:** reads, updates, replacements and deletes of one record by `_id` go straight to the record.
3. **Plans are cached** by the shape of the query, and dropped when indexes change.
4. **Filters and projections** run on the encoded records in Rust for scans, where they can.
5. **Each step is measured before and after** on the operations it targets: a few seconds on this machine, and the numbers go into this document. The full benchmark run, the comparison with SQLite and MongoDB and the plan 9.4 targets come after v1.0, as decided on 2026-12-15.

**Out of scope:** new features, the server mode, and anything that changes results. M6 must not change what any operation returns or raises.

## 3. Decisions

| Question | Decision |
|---|---|
| Codec | Rust, in the same format (version 1). The Python codec stays as the reference: tests compare both on random records |
| Keys | Rust, in the same format. The `_id` of an operation is encoded once |
| Fast path | `{"_id": value}` and nothing else, with `find_one`, `update_one`, `replace_one`, `delete_one` and their `find_one_and_*` forms. Everything else takes the general path |
| What the fast path keeps | Transactions, TTL, read-only, time limits, metrics and the slow log: it calls the same functions as the general path, minus the planning |
| Plan cache | Per cluster, by the filter's exact key (structure, values and their types); plans kept with the collection layout they were made for, one per sort and hint, so a change to the indexes makes them again (step 4) |
| Filters in Rust | On the stored bytes, with three answers: matches, does not, cannot tell. Comparisons, `$in`, `$exists`, `$not` and the logical operators, on fields and paths through dicts; anything else, and every record it cannot vouch for, goes to the Python predicate (step 5) |
| Projections | Records are decoded with only the top-level fields that the query needs: those its projection looks at, and those its filter, sort and record expiry read. The projection then runs on that part, as before, so it gives what it gives on the whole record (step 8) |
| Async | Short operations complete their future directly, without `wrap_future` and `shield` layers (plan 8.8) |
| Log records | The first change of a page after a checkpoint logs the page; later ones log the bytes that changed. Commit records get format 2; the log segments keep version 2, and records of format 1 are still read (step 7) |
| Allocator and build | mimalloc in the extension. Profile-guided optimisation for the wheel that is deployed (`benchmarks/pgo.py`); development builds and CI stay plain. x86-64-v3 was measured twice, the second time on PGO builds in M7, and is not used (step 3) |

## 4. Steps

Written as a whole, then tested once, as agreed on 2026-12-15. Each step notes its numbers here when it is measured.

1. **Codec and keys in Rust.** The record codec (2026-12-18, the benchmark record of about 300 bytes): encoding 10.7 → 1.2 µs, decoding 7.1 → 1.1 µs; `find_one` by `_id` 108 → 72 µs. Rust handles the usual records, and leaves the rest to the Python codec: subclasses and other mappings, naive or non-UTC datetimes, integers beyond 64 bits, and everything that is an error, so every message stays as it was. Property tests hold the two to the same bytes and values, also for damaged records. Keys: an int 2.56 → 0.49 µs, a str 0.91 → 0.32 µs, a float 3.75 2.94 → 0.62 µs, in the same way: floats get their exact decimal digits in Rust too, and `Decimal`, `UUID` and the rest are left to Python. `find_one` by `_id`: 108 → 60 µs after both.
2. **Fast paths by `_id`.** `find_one({"_id": value})`: 60 → 16 µs (108 at the start of M6). It reads the record by its key, then applies TTL and the projection, and it is counted, timed and logged as a find with the plan the planner would choose (`IDHACK`). Only values whose key means the same whatever the settings take it: `int`, `str`, `bytes`, `UUID`, `date`, finite floats and aware datetimes. Anything else, and any other filter, goes to the planner. Writes to `{"_id": value}` (`update_one`, `update_many`, `replace_one`, `delete_one`, `find_one_and_*`) find their record the same way and go on as before; `update_one` with `$inc` on the in-memory engine: 107 → 72 µs, the rest being the update, the indexes and the commit.
3. **Built for the server's CPU.** Measured on 2026-12-19, each build against the plain release build (fat LTO, one codegen unit), alternately in fresh processes, the median of four or five rounds:
   - **x86-64-v3** (AVX2): no change, within ±2% everywhere. The Rust code is at most a fifth of these operations, and none of it is a loop that wider vectors speed up. Not used for now: the package would have to refuse every CPU without AVX2, for nothing. It is measured again once filters run in Rust (step 5).

     Measured again in M7 (step 2 of `m7-v1.md`, 2026-12-21), with PGO builds of both and filters in Rust, over 57 operations: 0.98–1.04 against plain x86-64. Nothing was 3% faster, and aggregation and updates on disk were 2–4% slower. **Not used.**
   - **mimalloc** as the allocator of the extension's Rust code: `insert_many` on disk 78 → 43 µs a record, `update_one` on disk 197 → 170 µs, `find_one` through an index on disk 100 → 85 µs, a scan with a filter 137 → 126 ms for 30,000 records, encoding a record 1.09 → 0.65 µs, an int key 0.46 → 0.22 µs. Kept.
   - **Profile-guided optimisation** on top, trained on `benchmarks/bench.py`: another 6–9%. On disk, `find_one` by `_id` 21.3 → 19.8 µs, `insert_many` 42.9 → 39.6 µs a record, `find_one` through an index 84 → 79 µs, scans and counts 6–9% faster; decoding and encoding records 8–11%; `update_one` 3%. Development builds and CI stay plain; `python benchmarks/pgo.py` builds the wheel to deploy, and with `--test` runs the test suite against it. The instrumented build and the final one must both name their target: otherwise Cargo hashes the crates differently, the names of the functions change, and most of the profile finds nothing to apply to.
4. **Plan cache and the work of each call.** Measured first (memory engine, 20,000 records): `find_one({"name": x})` through an index takes 78 µs, against 21 µs for the `_id` fast path. Choosing the plan is the smaller part of the difference: compiling the filter takes 2.8 µs, its bounds 6 µs, the planner 4.4 µs. Reading the collection's metadata takes 5.4 µs, because every operation encodes its catalog key, reads the record and decodes it and its index list again, three times in an `update_one`. The cursor's machinery takes about half: a cursor object, five generators, a lease, and closing them. So:
   - **The collection's layout is cached by the bytes of its catalog record**: its tree, its indexes, those that make records expire, decoded once. A snapshot that sees other metadata reads other bytes, so transactions and index builds need nothing special, and a cached layout cannot go stale. The metadata is shared: nothing may change it, and nothing does.
   - **`find_one` without the `_id` fast path** plans and runs its query without a cursor: the same plan and the same checks, counted, timed and logged the same way.
   - **Bounds** are taken from the filter by plain functions. The old nested ones referred to themselves, so every query left a reference cycle of 19 objects for the garbage collector: 5 µs a query instead of 2. No operation leaves one now; a test counts them.
   - **Writes that do not return the record** (`update_one`, `update_many`, `replace_one`) decode it once, not three times.
   - **The plan cache.** Inside a real call, compiling, bounding and planning cost 23 µs of the 51 left, more than they cost alone. A filter that comes again is not compiled, bounded or planned again: the cluster keeps its compiled form by the filter's exact key, and its plans with the layout they were made for, one for each sort and hint. A new layout is a new object, so a plan is made again after any change to the indexes. The key holds the filter's structure and each value with its type, so two filters share an entry only when they are the same filter, shown the same way: `1`, `1.0` and `True` have different keys. Values that `==` does not pin down that far keep a filter out of the cache, and it is compiled every time as before: a float zero (its sign) or NaN, a `Decimal` (its exponent), a datetime in a zone other than UTC, a dict compared whole (the cache would keep the caller's dict), objects of other types, keys longer than 512 items. The cache holds 1,024 filters per cluster and starts again empty when full. It holds the filters' values, in memory only. `explain()` returns a copy, because plans are shared.

   Measured on 2026-12-19 with the mimalloc build, 30,000 records, memory engine / disk: `find_one` by `_id` 21.2 / 22.2 → 12.1 / 12.7 µs; `find_one` through an index 78 / 85 → 32 / 38 µs; `update_one` by `_id` 103 / 169 → 76 / 139 µs; `find(...).limit(10)` without an index 11–13% faster. Scans and counts are unchanged: their cost is in each record, which is step 5.
5. **Filters on encoded records.** A scan decoded every record into a Python dict and ran the compiled predicate on it: about 4 µs a record, 120 ms for 30,000 records. Now the compiler also describes the filter to a `Matcher` in Rust (`crates/senorita-python/src/matcher.rs`), node by node, from the same values and keys as the predicate. The matcher looks at the bytes of each stored record: it matches, it does not, or the matcher cannot tell. Only the records that match are decoded; for those it cannot tell about, the predicate decides on the decoded record, as before.
   - It knows `$eq`, `$ne`, `$in`, `$nin`, `$gt`, `$gte`, `$lt`, `$lte`, `$exists`, `$not`, `$and`, `$or` and `$nor`, on fields and on dotted paths through dicts. It leaves to the predicate `$regex`, `$type`, `$all`, `$size` and `$elemMatch`, paths that go into an array, and values whose keys Python makes (`Decimal`, integers beyond 64 bits).
   - It answers for no record that the decoder would refuse, so a damaged record still raises `CorruptionError` when it is read. In the one pass that finds the fields it checks the whole record as the decoder does, and of a field named twice it takes the last, as the decoded dict does.
   - It compares by the keys of `keys.encode_key`, as the predicate does; an int target is compared with stored ints, and a str with stored strs, as they are, because they order as their keys do.
   - `count()` does not decode the records that the matcher says match. `explain()` counts the records examined as before: up to the last one looked at.
   - The matcher is made when a query first scans more than a few records, and kept in the plan cache. Lookups of one record never make one.
   - Property tests hold the matcher to the predicate on random records and filters, and on damaged records.

   Measured on 2026-12-19, 30,000 records, memory engine / disk: a scan with a filter on two fields 116 / 123 → 21 / 26 ms; `count()` with a filter 105 / 114 → 26 / 31 ms; `find(...).limit(10)` without an index 279 / 313 → 115 / 144 µs. The matcher looks at a record of about 200 bytes in 0.26 µs. Lookups through an index are unchanged.
6. **Async without layers.** Every async call went to a `ThreadPoolExecutor` through `run_in_executor`, and its result came back through a `concurrent.futures` future, `wrap_future`, a chain of callbacks and `asyncio.shield`: 125 µs for a call that does nothing, on the benchmark machine. `find_one` by `_id` took 168 µs through the async API, 10 µs sync. The cluster's runner now has threads of its own. They take calls from a queue and hand each result straight to the event loop's future, and the loop takes every result that is ready each time it is woken, so calls that finish together share one wakeup. Cancellation keeps its meaning without `shield`: a cancelled caller waits until its call's thread is done with it. The threads are daemons; at exit the runner lets them make the calls they were given, as an executor would.

   Measured on 2026-12-19, memory engine / disk with relaxed durability, µs a call: `find_one` by `_id` one at a time 168 / 164 → 136 / 137, 16 at once 110 / 111 → 50 / 50, 64 at once 99 / 97 → 30 / 30; `update_one` one at a time 233 / 306 → 200 / 265, 16 at once 178 / 243 → 109 / 179; `insert_one` 16 at once 148 / 194 → 84 / 144. What is left of a call is mostly the operating system waking a thread, then the event loop. Running short reads on the loop's own thread would save that, but the loop must never call the engine: a read may wait for the disk or for a lock. So it is not done. An endpoint that makes several calls in a row runs faster as a plain `def` endpoint with the sync API ([FastAPI guide](../fastapi.md#async-def-or-def)).
7. **Smaller log records.** A commit logged every page it changed whole: an `update_one` wrote 9 to 12.5 KB to the log, depending on the pages it changed, and 31 to 35 KB when it changed an indexed field. Now a page goes in whole only the first time it changes after the redo point of the last checkpoint, where replay starts; after that only the runs of bytes that each commit changed go in, with a checksum of the version they were made to, which replay checks before it patches (`pager::delta`). Replay therefore meets every page whole before any change of it, and the whole page still repairs a page torn by a crash. A change of more than half a page is logged whole. The commit record's format byte goes from 1 to 2 (the segments keep version 2), and records of format 1 are still read. Salvage rebuilds a page from its newest whole image and the changes after it.
   - **Why replay always finds the whole page first.** A checkpoint takes its redo point while it holds the store's writer mutex, and a commit chooses between whole page and changed bytes, and appends its record, while it holds the same mutex. A page's LSN is the start of the record that last changed it. So a record of changed bytes always follows a record of the same page at or after the redo point it was made against. Recovery replays from the last saved checkpoint, a backup from the checkpoint it began with, and a restore to a point in time from its backup: none of them starts after a redo point that a later record was made against.
   - **Found by the soak test:** that alone was not enough. A page got its id only on its way to the disk, in memory and unlogged, so a new page was logged with none; after it was evicted, its next change named a version with the id as its base, and recovery refused the log. Pages now get their id when they are logged, and a test writes a new page out between two changes before a crash.

   Measured on 2026-12-19 with `walbench.py` (20,000 records of about 300 bytes with an index on one field, on disk, before → after, median of three rounds in fresh processes): an `update_one` with `$inc` logs 9.0 → 4.1 KB, and 31 → 10–12 KB when it changes the indexed field. It still changes several pages, because each update also keeps the old version for snapshots. In µs an operation, with relaxed durability: `update_one` 134 → 120, of the indexed field 276 → 198, `insert_one` 219 → 163. With durable commits: 443 → 379, 627 → 504 and 555 → 374. Encrypted clusters gain as much.

   A first run had the durable `update_one` at 1,671 µs after the change. That was the disk. On this machine, one or two `fsync` calls take 100–500 ms about once in ten runs, before the change as well as after it, with encryption and without, and 400 updates then average four times their usual time. Plain writes and `fsync` calls in a loop, without Senorita, do the same after a burst of writes.

8. **Projections on encoded records.** A query with a projection decoded each record whole, then threw most of it away: for 30,000 records of about 300 bytes, keeping 2 fields took as long as keeping all. Now Rust decodes only the top-level fields that the query needs (`Fields`, in `crates/senorita-python/src/codec.rs`): those its projection looks at, and those that its filter, its sort and the expiry of records read, for the records the matcher cannot vouch for, for sorting in memory and for the token of the next page. Then the projection runs on what was decoded, and gives what it gives on the whole record.
   - Each list of fields comes from the code that reads them. The filter compiler records the fields that the predicate reads, as it compiles them; the projection's own parser gives those it looks at. A field excluded only in part is decoded whole.
   - The fields left out are checked as the decoder checks them (the matcher's `check`), without making Python objects. A record the decoder would refuse is decoded whole, and raises what it raised.
   - Compiled projections are kept by their spec, as filters are since step 4: compiling one again took 2.5 µs of every call.
   - Writes, `find_one_and_*` and aggregations decode whole records, as before.

   Measured on 2026-12-20 with the PGO build, memory engine / disk, before → after: a scan of 30,000 records keeping 2 fields 96 / 101 → 75 / 78 ms; leaving out one field 106 / 108 → 102 / 103 ms; a filtered scan keeping one field 24.0 / 27.4 → 21.9 / 25.6 ms; 3,000 records of 10 KB keeping one field 11.9 / 29.4 → 8.7 / 27.0 ms; `find_one` by `_id` with a projection 20.4 / 20.4 → 15.9 / 15.9 µs. Without a projection, lookups by `_id` are unchanged (12.5 µs). A `find_one` through the matcher without a projection measures 45.6–46.0 → 46.3–46.4 µs, within the spread of the scans that did not change. In the plain build the same query was 3% slower, but a fresh build of the old code reproduced the old time, forcing `check` inline changed nothing, and the PGO build lays the code out by profile: the plain build's difference is where the new code put the old.

## 5. Risks

| Risk | Answer |
|---|---|
| The Rust codec differs from the Python one by a byte, and old files read wrong | Property tests encode and decode random records with both: every type, NaN and -0.0, big integers, dates at the limits, deep nesting, long texts |
| A fast path skips a check that the general path makes | It goes through the same functions for TTL, limits, transactions and health. The shared test suite runs with and without it |
| A cached plan outlives an index | A plan is kept with the layout object it was made for, and a changed catalog record is a new layout. Tests change indexes and expiry between queries |
| Two different filters share a cache entry | The key holds every value with its type; values that `==` does not pin down keep a filter out of the cache |
| The matcher answers otherwise than the predicate | It answers only where it is exact, and says "cannot tell" for everything else, damaged records included. Property tests hold it to the predicate on random records, random filters and damaged bytes |
| A query decodes too few fields of a record | Each list comes from the code that reads the fields: the filter compiler records those the predicate reads, the projection's own parser those it looks at, and the sort and the expiry add theirs. Property tests hold each to it, and the tests of queries fail when any one is left out |
| Delta log records cannot repair a torn page | The first change after each checkpoint logs the whole page, as PostgreSQL does with full-page writes |
| Speed work hides bugs | Nothing is dropped from the tests; the long randomized runs and the soak program run at the end, as in M5 |

## 6. Left for later

Not done in M6. The [M7 design](m7-v1.md) did the first three: vacuum in its step 1, the others in step 8 (points 80 and 77).

- **Vacuum holds writers up.** While a vacuum round runs, every read and commit waits for the engine's latch: 20–60 ms twice a second, as long as something was written since the last pass, because a pass looks at every version, live ones too. Steps of 2,000 versions instead of 10,000 hold the latch at most 5 ms instead of 21 in a step alone, but did not remove the waits inside a workload (2026-12-19): something else in a round holds the latch that long, and it needs a profile first.
- **A count through an index** that makes no Python rows.
- **Cost-based plans,** which the plan's roadmap lists for M6: plans are still chosen by rules.
- **The async API's thread hop**, about 0.1 ms a call (step 6).
