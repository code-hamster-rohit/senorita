# M3 design: MVCC, transactions, group commit and async

**Status:** implemented: all seven steps (Rust MVCC, storage interface v2, transactions, streaming and snapshot lifetimes, group commit, relaxed durability, the async API). Written at the end of M2 (2026-12-12), so the work can start cleanly in a new session. Read this document, readme sections 8.6–8.8 and the M2 code it refers to before coding. The "As built" notes record where an implemented step refined the design.

## 1. Goals and exit criteria

From readme section 13 (M3):

- **Snapshot isolation.** A reader sees the database exactly as it was at one moment. Readers never block writers, writers never block readers, and nobody ever sees a half-applied write.
- **Multi-record transactions** with optimistic concurrency control (first committer wins). This means `cluster.transaction()`, `run_transaction(fn)` with automatic retry, and single-record operations that never surface `WriteConflict`.
- **Concurrent writers with group commit,** so durable throughput grows with the number of writers.
- **The async API,** with cancellation safety and backpressure.
- **Exit criteria:** concurrent model tests and stress tests show no anomalies; the async suite is clean under asyncio debug mode.

**Out of scope:** `serializable` isolation (tier "Later"; write skew stays possible and is documented), replication, and spilling large write sets to disk.

## 2. What M3 removes

These M1/M2 compromises all exist because the btree engine has no snapshots:

| Today | After M3 |
|---|---|
| An engine-wide `RwLock`: readers wait while a batch applies | MVCC: readers read their snapshot timestamp and never wait |
| `scan` copies its whole range in one call to stay consistent | Cursors stream in chunks at one snapshot timestamp |
| `_bounded` in `client/_planner.py` re-reads 4× when filtering leaves too few rows | Plain chunked streaming with early stop |
| `Cluster._write_lock` serializes **all** writes, including their read phase | Writers run concurrently; only the commit itself is serialized |
| Index builds block writes to the collection | Online builds, made correct by OCC on index keys (section 7.4) |

## 3. The key decision: MVCC lives in the Rust engine

The versioning goes **inside the btree engine**, as versioned keys. The Python layer only gains "read at timestamp T" and "commit with conflict check".

The alternative, versioning in Python on top of the engine, was rejected. Every read would pay per-record Python work, and the M2 benchmark shows the Python layer is already the bottleneck (`docs/benchmarks.md`).

The memory engine gets the same semantics in Python. Its copy-on-write snapshots already give isolation (section 6).

## 4. Btree engine storage format (format version 2)

### 4.1 Versioned keys

Every tree, including the directory tree, stores versions:

```
stored key   = escape(user_key) + be64(u64::MAX - commit_ts)
stored value = u8 kind (0 = value, 1 = tombstone) + value bytes
escape(k)    = k with 0x00 -> 0x00 0xFF, then terminator 0x00 0x01
```

- **Why escape:** escaping makes stored keys prefix-free, whatever the caller passes. The version suffix then never interferes with ordering between user keys, and `[lo, hi)` ranges on user keys map to ranges on stored keys. Python's keys are already prefix-free, but the engine must not depend on that.
- **Newest version first:** the inverted timestamp orders a key's versions newest first, so a point read is a single seek to `escape(key) + be64(MAX - read_ts)`. The first entry at or after that position, if it belongs to the same user key, is the newest version visible at `read_ts`.
- **Deletes and drops:** a delete writes a tombstone version. `DropTree` writes a tombstone for the tree's directory entry. The tree's pages are freed only by vacuum (section 4.5), because older snapshots may still read the tree.

### 4.2 Timestamps

- **Counter:** `commit_ts` comes from one u64 counter, incremented per commit.
- **Persistence:** `last_ts` is stored in **pager root slot 1** (slot 0 is the directory, `DIRECTORY_SLOT`). Root slots belong to the pager's meta state, which every WAL commit record already logs (`MetaState`), so recovery restores `last_ts` with no extra record.
- **Visibility:** `visible_ts` is the newest timestamp whose commit and every earlier commit are **durable**. New snapshots read at `visible_ts` (section 5.2).

### 4.3 Reads at a timestamp

All engine reads gain a `ts` argument and return only the newest non-tombstone version at or before it:

- **Point reads:** `get(tree, key, ts)` and `get_many(tree, keys, ts)` are each one seek per key.
- **Range scans:** `scan(tree, lo, hi, reverse, limit, ts)` walks stored entries in the range, groups them by user key and emits each key's visible version. In reverse scans, a key's versions arrive oldest first, so collect the group and then decide.
- **Index lookups:** `index_fetch(index, primary, ranges, reverse, dedupe, limit, ts)` reads index entries and primary records at the same `ts`. One consistent call is no longer required, because every call at the same `ts` sees the same state.
- **Counting:** `count(tree, ts)` is a visible-key walk, O(n). Cached counts can come later.
- **Directory lookups** (tree number → root page) are versioned too. A tree created after `ts`, or dropped before it, is invisible at `ts`.

### 4.4 Commit with conflict detection

`commit(ops, read_ts) -> commit_ts` runs under the store's writer mutex, which is held for validation and apply only (section 5):

1. **Validate (first committer wins):** for every user key the batch writes, including index and catalog keys, find its newest version of **any** timestamp. Pending, not-yet-visible commits count. If that timestamp is greater than `read_ts`, raise `WriteConflict` (a retryable error).
2. Assign `commit_ts = last_ts + 1`.
3. Apply the ops as new versions inside one pager batch (`Store::begin`), and set root slot 1 to `commit_ts`.
4. Append the WAL commit record, without waiting for `fsync`; see section 5.

`read_ts = None` means a blind write with no validation. Only internal maintenance (vacuum, cleanup) may use it.

**As built (step 1):**

- **Trees count too.** Validation also fails if a tree the batch touches was created or dropped after `read_ts`, so a write can never bring back a tree dropped concurrently. A drop doesn't conflict with concurrent writes into the tree: it removes them as well, as if it had run second.
- **No-op writes write nothing.** Deleting a key that has no value, or dropping a tree that doesn't exist, adds no version. Such ops are still validated. The memory engine must match.
- **Timestamps are checked.** Reads and commits at a timestamp newer than `visible_ts` are refused. So are timestamps older than the vacuum horizon, which is the largest `oldest` any vacuum has used, or `visible_ts` at open, since snapshots don't survive a restart. They fail with `SnapshotTooOld`, which Python receives as `InvalidOperation`.
- **An empty batch** commits nothing and returns `visible_ts`.
- **Readers still share a structure latch** with commits, because the B+tree changes pages in place and has no page-level latching. A commit or vacuum holds it exclusively while it changes pages; step 5 must keep the wait for `fsync` outside it.

### 4.5 Vacuum

- **What it removes:** the engine keeps a registry of active snapshots (`id → ts`). With `oldest = min(active ts)` (or `visible_ts` when none are active), for each user key it keeps every version newer than `oldest` and the newest version at or before `oldest`, and deletes the rest. If that kept version is a tombstone with nothing newer, it deletes every version of the key.
- **Dropped trees:** once the directory tombstone is older than or equal to `oldest`, the tree is freed with `BTree::destroy`.
- **How it runs:** incrementally, with a budget per call and a resume cursor. It's triggered by a background thread every N commits and also at checkpoint. Its writes go through the normal commit path, so they're logged and crash-safe.

**As built (step 1):**

- **Called explicitly for now.** `Engine::vacuum(budget)` is called explicitly; the background trigger comes in step 4. Each call is one WAL transaction that pins at most half the cache's pages.
- **Dropped trees are emptied in chunks** with ordinary B+tree deletes, not with one `BTree::destroy`, so a big tree never has to fit in the cache. A tree's directory version is deleted in the same transaction that frees its last page.
- **Tombstone order.** When every directory version of a tree is garbage, the newest one, a tombstone that hides the older ones, is deleted last.
- **Possible refinement:** keep only the versions that some registered snapshot actually reads, instead of every version newer than `oldest`. One old snapshot would then no longer pin all later history.

### 4.6 Format version

- **Bump** `FORMAT_VERSION` in `pager/mod.rs` from 1 to 2.
- **Refuse older files too:** the pager currently refuses only *newer* versions. It must also refuse older ones, with an `IncompatibleFormatError` explaining that clusters created by M1/M2 builds aren't readable: export with the old build, then import with the new one.
- **No migration tool:** there's no released version yet, so none is needed.

## 5. Group commit for concurrent writers

Today `Engine::apply` holds the engine `RwLock` through the WAL `fsync`. The new sequence:

```
lock writer mutex
  validate -> assign commit_ts -> apply versions to pages -> wal.append (no fsync)
  record (commit_ts, lsn) in the pending list
unlock writer mutex
wal.sync(lsn_end)                  # group commit: one fsync covers many writers
mark commit_ts durable; advance visible_ts over the longest durable prefix
return commit_ts                   # the caller learns of success only now
```

### 5.1 Why releasing the mutex before `fsync` is safe

- **Readers can't see it early.** They read at `visible_ts`, so they ignore versions of commits that aren't durable yet, even though those versions already sit in pages.
- **Pages can't reach disk early.** The pager's write-ahead rule (`LogSync::flush_to`) still guarantees that a page holding a version is written only after the WAL is durable past it.
- **A crash before `fsync`** loses only commits that were never acknowledged or made visible. Recovery replays the durable WAL prefix and restores `last_ts`.

### 5.2 Visibility order

`visible_ts` advances only over a contiguous durable prefix of commit timestamps. If commit 7 becomes durable before commit 6, it stays invisible until 6 is durable too, so snapshots are always a prefix of history.

### 5.3 Failed `fsync`

The WAL becomes unusable (M1 behavior). Every pending commit fails with an `Io` error and none becomes visible. The process must reopen the cluster and recover.

### 5.4 Pager batches

`WriteTxn` currently holds the store writer mutex for the whole transaction. With OCC, the engine builds the batch only at commit time, inside the mutex: Python buffers writes privately. So `begin → apply → end_batch(Some(lsn))` still happens entirely inside the mutex, and only the wait for `fsync` moves outside it.

### 5.5 Also for step 5 (found while auditing step 4)

- **Vacuum syncs inside the latch too.** The background vacuum (step 4) runs one step every 0.5 s under write load, and each step commits a WAL transaction, `fsync` included, while holding the structure latch exclusively: every read and write pauses for it. Its sync must move outside the latch like a commit's.
- **Small reads hold the GIL** (section 7.2). Once commits stop syncing inside the latch, a reader that evicts a page whose WAL record is not durable yet would sync while holding the GIL. Either such reads release the GIL first, or eviction prefers pages that are already durable.

### 5.6 Group commit as built (step 5)

Planned on 2026-12-14 from the M3 code, then built. Only the btree engine changed: the binding already released the GIL for a whole commit, so Python threads share syncs with no change to the Python layer.

```
latch, exclusive:
  check read_ts -> validate (pending commits count) -> commit_ts = last_ts + 1
  apply versions -> append the WAL record, no sync -> pages get its LSN
  last_ts = commit_ts
release the latch
wal.sync(end of the record)          # leader/follower: one fsync for all appended so far
visible_ts = max(visible_ts, commit_ts)
checkpoint if the WAL passed checkpoint_wal_size (takes the latch again)
```

- **No pending list.** Commit timestamps and WAL positions are both assigned under the exclusive latch, so they rise together, and the WAL becomes durable as a prefix. A durable commit therefore implies that every earlier one is durable, and raising `visible_ts` to its timestamp keeps snapshots a durable prefix (5.2) with no bookkeeping. An earlier committer may still be on its way back: its commit is durable, only its caller doesn't know yet.
- **Readers stop waiting for the disk.** Before, the latch was exclusive through every commit's `fsync`, so reads stalled for it. Now they wait only for the in-memory apply.
- **A conflict with a commit that isn't visible yet is reported once it is.** The loser syncs the log (sharing the `fsync` in flight) and publishes before raising `WriteConflict`, so its retry's snapshot includes the winner, as before. Without that, `run_transaction` could spend its retries against an invisible winner.
- **Syncs go through a second handle (found while measuring).** Windows serializes I/O on a synchronous file handle, so a `FlushFileBuffers` on the WAL's append handle held up the next append, made inside the latch, until it finished. Every commit got its own sync, and 16 threads committed no faster than one (engine alone: 3,173 commits/s, 1.0 commits per sync). Each segment now has a second handle used only for syncs; a flush covers the whole file, whichever handle wrote to it. With it, 16 threads reach 7,107 commits/s in the engine alone, with 3.8 commits per sync, and 5,745 durable inserts/s from Python, up from 2,710. The latch work left per commit, about 55 µs with 16 KiB pages and mostly the page images, now limits the batch size: smaller WAL records (logging changed bytes) are the next lever.
- **The store:** `WriteTxn::append()` returns the record's end without syncing. `WriteTxn::commit()` keeps append-then-sync, with rollback on failure, for the store's own callers.
- **Vacuum never syncs.** It removes only versions no snapshot can read. Losing a step in a crash is harmless: the versions come back as invisible garbage and the next pass removes them. And because the WAL is durable as a prefix, any later commit's sync covers the vacuum record. The write-ahead rule still keeps vacuum's pages off disk until their record is durable. This removes the stall every 0.5 s found in the step 4 audit (5.5).
- **Segments are deleted only once the log is durable to its end.** Committers sync outside the latch, so a checkpoint could otherwise delete a WAL segment that a sync in flight still uses. `Wal::remove_segments_before` first syncs the whole log; the store holds its writer mutex, so nothing is appended meanwhile, and every later sync returns at once. Checkpoints still flush pages inside the exclusive latch: a stall every `checkpoint_wal_size` (1 GiB) of WAL, as before.
- **Eviction prefers durable pages.** A dirty page whose record isn't durable can be written only after a WAL sync, so a reader evicting it would `fsync` inside the latch, with the GIL held for a small read. The S3-FIFO search passes over such frames as it does pinned ones and takes one, syncing, only when nothing else can go. Two details changed from the plan: the search reads the page LSN from the frame, since pages can change outside a batch, and a small-queue frame it passes over moves to the main queue, or the search could cycle through a small queue full of them.
- **Failed `fsync`** stays as in 5.3: the WAL refuses everything afterwards. Appended commits stay invisible, and their pages never reach the data file, because the write-ahead rule fails too. Reopen to recover.
- **Stats:** `BTreeEngine.stats()` reports `commits` and `wal_syncs`.
- **Tests (Rust):** the test VFS can now hold and count syncs, and it serializes I/O per handle as Windows does, so the group commit test fails (it did, when tried) if syncs ever share the append handle again. Eight concurrent commits share at most two syncs. A commit stuck in its sync is invisible to reads and new snapshots, a conflicting commit fails only once the stuck one is visible, and a disjoint commit is appended meanwhile. A failed sync fails every pending commit, and none becomes visible. Vacuum steps make no sync. Checkpoints run every 3 ms while four threads commit, on the real file system; back to back, they starved the committers, because Windows' SRW locks don't queue waiting writers fairly. Crashes during concurrent commits keep exactly a prefix of the commits. Eviction passes over unsynced pages.
- **Tests (Python):** the process-kill test gains a variant with four writer threads in the killed process. 200 rounds lost no acknowledged write.
- **Benchmarks** ([docs/benchmarks.md](../benchmarks.md)): durable single-record inserts from 1, 2, 4, 8 and 16 threads run at 2,044, 3,471, 4,430, 5,038 and 5,368 per second. SQLite falls from 3,204 to 546, since it lets one writer in at a time and each commit waits for its own `fsync`. At 16 writers that is 9.8× SQLite, which meets the readme's v1.0 target for this workload.
- **Not in this step:** fuzzy checkpoints, and the readme's durability modes. `relaxed` (publish without waiting for the sync) is the next step.

### 5.7 Relaxed durability (step 6)

Group commit makes durable writes from many threads fast, but a single thread still waits for one `fsync` per commit (about 2,000 commits/s on the benchmark machine). Some workloads would rather trade a little durability for speed: caches, logs, metrics, session stores. MongoDB's default on a single server is such a trade: it acknowledges a write before syncing its journal, then syncs every 100 ms.

- **Two modes,** chosen per cluster: `[durability] mode = "group"` (the default) or `"relaxed"`. The readme's third mode, `strict` (one `fsync` per commit, never shared), is dropped: with group commit every commit is already durable before it returns, so `strict` would only add cost.
- **What `relaxed` promises.** A commit returns, and is visible, as soon as its WAL record is written to the operating system, without waiting for a sync. A background thread syncs the log at least every `[durability] sync_interval` (default `100ms`). A crash of the process loses nothing, because the record is already in Windows' file cache. A power loss or an OS crash can lose about the last `sync_interval` of acknowledged commits; recovery still yields a consistent prefix of the commits. Readers may see a commit that a power loss then erases.
- **Engine:** `commit_with(ops, read_ts, Durability)`, where `commit()` means `Group`. A relaxed commit publishes its timestamp right after appending, without the sync. If it conflicts with a commit that isn't visible yet, it makes that commit visible without waiting for a sync. A commit that does wait for its sync still never returns before it is durable, even when relaxed commits made it visible earlier. `close()` and checkpoints sync the whole log, as before.
- **The flusher** is one thread per engine, started when the engine opens, so a failure to start it surfaces there. It wakes every `sync_interval` and syncs only if relaxed commits were appended since its last sync; it stops when the engine is dropped. A failed sync marks the WAL failed, as any failed sync does: the next commit reports it.
- **Python:** `Config.durability` (`"group"` or `"relaxed"`) and `Config.sync_interval`, from `[durability] mode` and `sync_interval` or `SENORITA_DURABILITY__MODE` and `SENORITA_DURABILITY__SYNC_INTERVAL`. The memory engine has nothing to sync and ignores them.
- **Tests:** a relaxed commit returns and is visible while syncs are held. The flusher makes it durable within the interval. A simulated power cut after relaxed commits recovers a prefix of them. Dropping the engine stops the flusher. A process-kill test in relaxed mode loses no acknowledged write.
- **Benchmarks:** add `senorita-btree` in relaxed mode, and SQLite with `synchronous=NORMAL` (in WAL mode, its commits survive a process crash but not a power loss: the same trade).

**As built (step 6):** as planned, with two refinements written into the bullets above: the flusher starts with the engine, so a failure to start it surfaces at open, and a relaxed loser makes the winning commit visible rather than waiting for it. Results:

- **Speed:** a single thread's relaxed inserts run at 6,056/s and its updates at 1,682/s, against 2,044 and 944 when each commit waits for its sync. From 8 writers on, both modes run at about the same 5,000–5,400 inserts/s, so the Python layer and the work under the latch, not syncs, limit them there. SQLite with `synchronous=NORMAL` does 23,713 single-threaded inserts/s, so the remaining single-thread gap is per-insert work.
- **Tests:** four Rust tests (returns before its sync, flusher syncs it; a relaxed loser doesn't wait for the winner's sync; a power cut loses only the unsynced relaxed commits; a process crash loses none), config tests, and the four-writer process-kill test in relaxed mode: 100 rounds lost no acknowledged write.

## 6. Memory engine

The memory engine is the semantic reference, so it must match the btree engine exactly:

- **Snapshots:** keep the existing copy-on-write snapshots (`storage/memory.py`) and add a `ts` to each.
- **Conflict detection:** keep, per tree, `last_commit_ts[key]`. `commit(batch, read_ts)` validates against it under the engine lock, then applies and bumps the counter. With no durability, a commit is visible immediately.
- **Cost:** a write after a snapshot copies the touched tree (O(n)). That's acceptable for an engine meant for tests and caches, and it's documented.

**As built (step 2):**

- **Trees are persistent B+trees** (`storage/_pmap.py`), not copy-on-write trees. The cost bullet above was wrong: every write takes a snapshot, so whole-tree copies made every write O(n). Single inserts on 20k records were 21× slower. A write now copies only its root-to-leaf path (O(log n)), and a snapshot copies the small table of tree roots. Nodes a commit creates are edited in place for the rest of that commit, so a bulk insert copies each path at most once. Single writes still cost about 15 µs more than before M3 (a snapshot, path copying, validation); bulk inserts are faster.
- **Conflict bookkeeping:** `key_ts` holds, per tree, the commit timestamp of each key in the tree's current incarnation. `tree_ts` holds the timestamp of each tree's newest creation or drop.
- **Deletions are forgotten.** Deleted keys and dropped trees go into a queue. Their entries are forgotten once no registered snapshot predates them, so a long-running cache doesn't grow. This happens automatically every 1024 deletions and on `vacuum()`. Afterwards, batches built on older snapshots are refused with `InvalidOperation`, as on btree.
- **Releasing never takes the lock.** A garbage collection can release a snapshot while the engine lock is held, so a release only appends to a deque, and the registry is tidied under the lock later.

## 7. Python layer

### 7.1 Storage interface, version 2 (`storage/base.py`)

```python
class Snapshot(Protocol):
    ts: int
    def get(...); def scan(..., limit=None); def count(...)   # as today, at self.ts
    def release(self) -> None                                  # idempotent; context manager too

class StorageEngine(Protocol):
    def snapshot(self) -> Snapshot        # registers it (vacuum keeps what it can see)
    def commit(self, batch: WriteBatch, read_ts: int | None, *, sync: bool = True) -> int
    def checkpoint(self) -> None; def close(self) -> None; closed: bool
```

`writer_view()` and `apply()` go away. Every current caller moves to a snapshot plus `commit`: the collection write paths, `Cluster._drop_unfinished_indexes`, and index builds. The btree view's `get_many` and `index_fetch` stay as optional capabilities, now with `ts`. Its `streaming = False` flag goes away, so the planner can delete `_bounded`.

**As built (step 2):**

- **`vacuum()` joined the interface.** On btree it runs a whole pass; on memory it forgets deletions.
- **Snapshots release themselves** when garbage-collected (`__del__`, cheaper than `weakref.finalize`). Reading a released snapshot raises `InvalidOperation` on both engines.
- **Validation costs one B+tree lookup per written key.** Descents used to decode every internal node on the way down, about 10 µs per lookup at 20k records, which made bulk inserts 15% slower. Descents now binary-search internal nodes in place, and point reads read only the cells they need (`btree::node::Cells`, `BTree::first_in`). Bulk inserts became 2.5× faster than before M3, and `find_one` 20% faster.
- **The cluster keeps its write lock until step 3.** `Cluster._writing()` gives each write path the lock plus a fresh snapshot. `Cluster._commit(batch, view)` commits with the snapshot's timestamp, so validation already runs on every write.
- **The btree snapshot keeps `streaming = False` until step 4**, as planned.
- `tests/test_engine.py` runs every engine test on both engines. That includes a model test that predicts every conflict; one-off runs used up to 300 seeds.

### 7.2 Transactions (`client/transaction.py`)

```python
with cluster.transaction() as txn:  # snapshot taken here
    txn["bank"]["accounts"].update_one(...)  # buffered privately
    txn["bank"]["accounts"].find_one(...)  # sees its own writes
# exiting commits (raises WriteConflict on conflict); an exception rolls back

cluster.run_transaction(fn, *args, max_retries=5)  # retries WriteConflict, jittered backoff
```

- **`Transaction` holds a snapshot plus a write set:** per tree, a sorted mapping from key to value, or `None` for deleted.
- **`TxnView`** implements `Snapshot` over both, merging `get` and `scan`. It sets `streaming = True` and offers no `index_fetch`, so the planner uses its generic lazy path.
- **Collections and databases are bound to a context:** either the cluster (an implicit transaction per operation) or an explicit `Transaction`. The write paths in `client/collection.py` (`_insert`, `_modify`, `_delete`, index maintenance, catalog changes) all read via `ctx.view()` and stage via `ctx.stage(batch)`, replacing `_writer_view()`, `_apply()` and `_write_lock`.
- **Implicit single-operation transactions** retry `WriteConflict` internally (bounded, for example 10 attempts with backoff). The README promises single-record operations never surface conflicts; after the bound, raise `WriteConflict` rather than spin forever.
- **Transactions are confined to one thread or task:** using one from two at once raises `InvalidOperation` (readme section 8.7).
- **Limits:**
  - `max_txn_duration` (default 60 s): an expired transaction raises `TransactionExpired` and releases its snapshot;
  - `max_write_set` (default 64 MiB): exceeding it raises `TransactionTooLarge`. The pager cache bound from M1 still applies at commit time.

**As built (step 3):**

- **Single operations never surface `WriteConflict`.** The design allowed raising one after the retry bound; instead, after 4 optimistic attempts with jittered backoff, an operation runs *alone*. A gate makes new operations and explicit commits wait, so that attempt cannot conflict. Only contended hot spots are serialised.
- **Contexts**: `AutoCommit` (the cluster's) and `Transaction` both offer `read()` and `write(op)`. `op(view, batch)` must have no effect besides its batch, because `AutoCommit` may run it again.
- **Write sets are persistent maps** (`_pmap`), one per tree, with a deletion marker. A cursor inside a transaction freezes the write set in O(1) and doesn't see the transaction's later writes.
- **A failed operation leaves the transaction usable.** Its batch is staged only if it succeeds: a `DuplicateKeyError` inside a transaction doesn't doom it.
- **Index DDL is refused inside transactions** (`InvalidOperation`), since index builds run as their own chunked transactions. Collection and database DDL can be part of a transaction.
- **`run_transaction(fn, *args, max_retries=5, **kwargs)`** calls `fn(txn, *args, **kwargs)` and retries only `WriteConflict`.
- **Confinement**: a transaction records the thread inside an operation; a second thread entering at the same time gets `InvalidOperation`. Sequential use from different threads is allowed, which is what the async API's thread pool needs.
- **`max_write_set`** counts every staged write, rewrites of a key included: a bound on memory, not the exact set size.
- **`max_txn_duration`** moves to step 4, with snapshot lifetimes.
- **Small reads keep the GIL** (fixed during step 4). The bindings released the GIL for every read, even a point read of a few microseconds. Each release wakes a thread waiting for the GIL, restarting its switch-interval timer, and the releasing thread took the GIL back before the woken one ran, so a thread looping over small reads could keep the GIL indefinitely. That hung step 3's CI on Linux in `test_concurrent_transfers_keep_every_snapshot_consistent`. Now reads of at most 256 entries run with the GIL held when the structure latch is free (`Engine::try_reader`); bigger reads, and reads that would wait, still release it. Small reads also got about twice as fast.

### 7.3 Cursors and snapshot lifetime

- **Cursors stream:** a cursor takes a snapshot on first iteration and releases it when exhausted, closed or garbage-collected (`weakref.finalize`).
- **Forgotten cursors:** a cursor that's never finished pins old versions. `max_txn_duration` bounds that too, and the oldest snapshot's age becomes a metric (`cluster.stats()`).

**As built (step 4):**

- **Every snapshot streams.** The planner reads in growing chunks (64 to 4096 entries) at the snapshot's timestamp. `_bounded`, `_read` and the `streaming` flag are gone, and so is the btree snapshot's `index_fetch`. Index scans fetch each chunk's records with one `get_many` call, so the btree still batches its point reads.
- **Snapshot tracking:** the cluster records every snapshot it hands out, weakly, with a lease that says how long it may stay open. A maintenance thread (one per cluster, every 0.5 s, holding the cluster weakly) expires the ones open too long. Reading an expired one raises `TransactionExpired`, whose message names the limit.
  - **A transaction's snapshot** expires `max_txn_duration` after the transaction began, however busy it is. The transaction also checks its own age on every use.
  - **A cursor's snapshot** expires once the cursor goes unread for `cursor_idle_timeout` (10 minutes, as in MongoDB): a slow consumer is fine, and only a forgotten cursor is cut off. Each `next()` sets a flag that the next round turns into a time. That costs nothing measurable per record, where reading the clock cost about 2%. An expired cursor fails at its next `next()`, even when it holds buffered records. A cursor inside a transaction falls under the transaction's limit.
  - **A single operation's snapshot** (`find_one`, `explain`, a write) never expires: it ends with the call.
  - **Changed in review (2026-12-14):** step 4 first expired every snapshot `max_txn_duration` after it was taken, which cut off slow cursor consumers and long single operations. A cursor that keeps being read now keeps its snapshot for as long as it lives; `oldest_snapshot_age` shows it.
- **Background vacuum:** the same thread runs one `vacuum_step(10_000)` per round when there were commits since the last complete pass. It isn't tied to commit counts or checkpoints, as the design said, which keeps it out of the commit path.
- **Metrics:** `cluster.stats()` reports `open_snapshots`, `oldest_snapshot_age` and `maintenance_error` (the last error the thread swallowed, or `None`).
- **Config:** `[transactions] max_txn_duration` (default `60s`) and `[limits] cursor_idle_timeout` (default `10m`) accept `500ms`, `60s`, `5m` or `1h`.

### 7.4 What OCC gives for free

- **Unique indexes across concurrent transactions:** two transactions inserting the same unique value both write the same index key. The second to commit gets `WriteConflict`, retries, then sees the first one's record and raises `DuplicateKeyError`.
- **Online index builds:**
  - **Writers maintain both** `ready` and `building` indexes.
  - **The builder** fills chunks, each its own transaction, from snapshots.
  - **Stale entries are impossible:** if a writer changes a record after the builder read it, the writer deletes or replaces that record's old index entries, which are exactly the keys the builder is about to write. That's a write-write conflict on those keys, and the builder's chunk retries.
  - **Records inserted after the builder's snapshot** are indexed by the writer.
- **Catalog changes conflict naturally:** they're tree writes too. Two transactions creating the same collection conflict, and so do concurrent tree allocations (the `next_tree` counter). The cost is a retry; that's acceptable.

**As built (step 3):** the online-build argument above has two gaps; a new engine op, `Check` (a key the batch depends on but doesn't write, validated like a write), closes both.

- **The writer's index delete can write nothing.** Deleting an index entry the builder hasn't written yet writes nothing (step 1's rule), so there is no version to conflict with, and the builder writes a stale entry. Fix: each build chunk checks every record it indexed, so any change to one of them makes the chunk retry.
- **A writer may not know the index exists yet.** A writer whose snapshot predates the index's registration doesn't maintain it, so the entries for its write go missing. Fix: every write to a collection checks the collection's catalog entry, so a write built on metadata that changed since its snapshot retries. Writers don't conflict with each other through it, because checks only conflict with writes.
- **Tests:** a concurrency test (indexes built while four threads write) catches the loss of either check, failing every run without the chunk checks and about a quarter of runs without the catalog check.

### 7.5 Async (`client/aio.py`)

- **The API:** `senorita.open_async(...)` returns an `AsyncCluster`, with async versions of database, collection, cursor and transaction, mirroring the sync API one to one.
- **Off the event loop:** each call runs the sync implementation on a dedicated `ThreadPoolExecutor`. The engine releases the GIL, so work runs in parallel. Async cursors fetch batches and prefetch the next one.
- **Cancellation:** cancelled before commit means rollback. Once commit has started, it's wrapped in `asyncio.shield`, so it finishes and the cancellation is delivered afterwards.
- **Backpressure:** a semaphore (`max_concurrent_ops`, default 1024) makes excess callers wait.
- **Keeping sync and async in step:** generate or test both surfaces from one shared test suite, so they can't drift apart.

**Plan for step 7 (2026-12-14):**

- **Opening:** `senorita.open_async(...)` takes `senorita.open`'s arguments. Await it, or use it with `async with`, which closes the cluster at the end; opening, which may replay the WAL, runs off the loop.
- **One thread pool per `AsyncCluster`** (`min(32, CPUs + 4)` threads, the standard library's default) and a semaphore of `max_concurrent_ops` (new, `[limits]`, default 1024). An `AsyncCluster` belongs to one event loop.
- **What is a coroutine:** every method that may touch the engine or a file runs the sync implementation in the pool. Handles (`cluster["db"]["coll"]`), cursor modifiers and properties stay synchronous, and `find()` and `aggregate()` validate at once, as in the sync API. `AsyncCluster.sync` gives the sync cluster to code running in threads.
- **Cancellation:** work running in a thread can't be stopped, so a cancelled caller gets `CancelledError` only once that work has finished. A started commit therefore completes, and nothing keeps running on the caller's behalf afterwards.
- **Transactions:** `async with cluster.transaction() as txn:` (or `txn = await cluster.transaction()`) takes the snapshot in the pool. The block commits when it ends; an exception, cancellation included, rolls it back. Operations run in pool threads one at a time, which the sync transaction's confinement allows. Rollback is in-memory work and runs inline. `run_transaction(fn, ...)` takes an async function and backs off with `asyncio.sleep`.
- **Async cursors** fetch records in batches in the pool (64, doubling up to 1024; `batch_size(n)` fixes the size), and prefetch the next batch while the caller consumes the current one. `last_token` points after the last record *returned*, not the last fetched. `close()` waits for a fetch in flight.
- **The shared suite:** the `cluster` fixture gains async variants. They drive the async API from the existing sync tests through an adapter running an event loop in a background thread, in debug mode. Every test using the fixture also runs through the async layer, and a callback that blocks the loop for over 100 ms fails the test.
- **Async-only tests:** cancellation at each await point, backpressure, prefetch and pagination tokens, concurrent `gather`, a FastAPI-style lifespan, and a parity test: every public sync method has an async counterpart with the same parameters. `async def` tests run in a fresh loop in debug mode, with the same slow-callback check, via a small conftest hook (no new dependency).
- **README:** status, limits, section 8.8, the storage interface in 8.2, sections 8.6 and 8.7, the error model's `IncompatibleFormatError` line, and a FastAPI example.

**As built (step 7):** as planned, with these findings and refinements. Running the whole suite through the async API found the first one.

- **A cursor could stop early.** The first async cursor marked itself finished as soon as a prefetch came back short, while the records that prefetch had fetched were still waiting to be returned, so `async for` could end before them. Now one buffer holds the batch being returned, and at most one fetch runs ahead, as a task that returns its records; the cursor ends only when both are used up.
- **Closing releases at once, in any thread.** A cursor released its snapshot when its generator was freed. Async cursors are read in pool threads and closed on the event loop, and on the free-threaded build, freeing an object that another thread created may wait for that thread. `close()` on a cursor or an aggregation cursor now closes the generator, which releases the snapshot in the calling thread. A test closes cursors while the thread that read them is still alive, on every engine and through both APIs. A *forgotten* async cursor is different: it can be freed only once the batch it started fetching ahead has arrived, since that fetch reads its snapshot. CI's free-threaded run showed this: there the test thread reached `gc.collect()` before the fetch had finished, so the test now waits for the release instead of expecting it at once.
- **Ctrl-C reaches only the main thread.** `test_interrupted_build_is_cleaned_up` simulates Ctrl-C by raising `KeyboardInterrupt` inside an index build. Through the async API the build runs in a pool thread, and asyncio lets a `KeyboardInterrupt` from awaited work escape the event loop instead of reaching the awaiting task; that stopped the test's loop, and the test hung. A real Ctrl-C never arrives in a pool thread, so that test runs through the sync API only (`sync_only`), and the test adapter now fails a test whose event loop died instead of waiting forever.
- **A precise check joined the timing one.** The plan relied on asyncio's reports of callbacks that hold the loop for over 100 ms. They are coarse: on test data, an engine call made on the loop by mistake takes about a millisecond and goes unnoticed. They are also noisy, because wall time counts time the operating system spends running other threads: while the machine was busy, steps that only hand work to the thread pool took 117 and 123 ms. The test harness now records every storage engine read or write made on a thread that is running an event loop, however brief, and fails the test (releasing a snapshot is allowed: closing a cursor and rolling back do it inline). And it times every callback itself: one that keeps the loop's thread computing for over 100 ms fails, and so does one that holds the loop for over a second, whatever it does (a sleep, a lock, I/O). Time spent collecting garbage, which stops every thread, counts for neither. Tests show that each check catches what it should.
- **Threads start at open.** A `ThreadPoolExecutor` starts a thread when work arrives and none is idle, and the caller waits until the new thread runs. An async cursor submits its next fetch the moment the last one ends, often before that thread counts as idle again, so the pool grew from the event loop's thread. On a busy machine that wait took 148 ms in a local run and over 100 ms in CI's free-threaded run; all four slow callbacks the check reported were that submit. The pool now starts all its threads while the cluster opens, from its first thread, and a test checks that operations start none.
- **Debug mode has its own cost.** In debug mode asyncio records where every task and callback was created: about 0.7 ms per task on the benchmark machine, against 2 µs without debug mode. A test step that started 200 tasks at once passed the 100 ms limit by itself, so tests start at most 10 tasks per step of the loop.
- **Smaller changes:** reprs mirror the sync ones (`<AsyncDatabase 'shop' in a transaction>`). The parity test leaves out `read`, `write` and `in_transaction`, the transaction's protocol for the library's own use.
- **Speed** ([docs/benchmarks.md](../benchmarks.md)): the thread hop costs about 0.17 ms per operation at the median; a point read takes 111 µs through the sync API and 278 µs through the async one. One event loop tops out near 5,900 inserts/s on the memory engine, against about 11,000 from threads, because the loop's own work for each operation is serial. Group commit still works: durable inserts rise from 1,416/s for one caller to 3,775/s with 64 tasks, and 16 tasks do 3,200/s, 5.9× SQLite with 16 threads. The faster path of readme section 8.8 (Rust futures, no thread hop) moves into M6.
- **Tests:** the Python suite grew from 748 to 1,188 tests, most of it the shared suite running through the async API; two of them are the async variants of the interrupted-build test, skipped. The free-threaded CI run found one more race, described above.

## 8. Testing plan

**Rust (`senorita-core`):**
- Versioned reads compared against a model (a `BTreeMap` of key → versions) under random commits, deletes, drops and reads at random past timestamps.
- Conflict detection: overlapping write sets conflict, disjoint ones don't, and pending commits count.
- Vacuum safety: for every active snapshot, every read is identical before and after vacuum.
- Crash tests extended: a commit is never visible before it's durable; `last_ts` and `visible_ts` survive recovery; visibility is always a durable prefix (section 5.2).
- Group commit: N threads committing concurrently, all durable before returning, with fewer `fsync` calls than commits.

**Python (both engines):**
- The whole existing suite must pass unchanged, except where it relies on writer_view.
- **Anomaly tests:** no lost updates under concurrent `$inc` (implicit transactions); read-your-writes; no dirty reads; no non-repeatable reads within a transaction. Write skew is shown possible, with a test that documents the README's warning.
- **A Hypothesis stateful model** of interleaved transactions (begin, read, write, commit, rollback) against a reference implementation of snapshot isolation.
- Stress: many threads mixing transactions and single-record writes, ending with index exactness (the M2 invariant) and `cluster.check()`.
- Async: the shared suite under asyncio debug mode with a slow-callback threshold; cancellation at every await point.
- Benchmarks: add concurrent-writer workloads and re-run the baseline.

## 9. Step plan

Each step ends green (tests, lint, clippy, Python 3.15 on Windows), with a check-in before the next. Linux and macOS were dropped during step 4 (readme, Supported platforms).

1. **Rust MVCC:** versioned keys, snapshot registry, reads at `ts`, `commit(ops, read_ts)` with validation, `last_ts` in root slot 1, format version 2, vacuum. The engine stays single-writer and `fsync`s inside the lock for now.
2. **Storage interface v2 and the memory engine,** with both engines passing a shared engine-level test suite. Python callers move off `writer_view` and `apply`.
3. **Transactions:** `Transaction`, `TxnView`, the context binding, `run_transaction`, implicit retries, removal of `_write_lock`, unique and online-build semantics, the anomaly tests.
4. **Streaming cursors:** snapshot lifetimes, `max_txn_duration`, delete `_bounded` and `streaming`, background vacuum, metrics.
5. **Group commit in the btree engine** (section 5), crash and concurrency tests, the new benchmarks.
6. **Relaxed durability** (section 5.7): the `relaxed` mode with a background flusher, its tests and benchmarks.
7. **The async API,** the shared async suite, and README updates: status, limits, sections 8.6–8.8, the storage interface in section 8.2 (now `snapshot`/`commit`/`vacuum`), and the error model's `IncompatibleFormatError` line, since older formats are refused too.

## 10. Risks

| Risk | Mitigation |
|---|---|
| Vacuum deletes a version a snapshot still needs | Registry-driven `oldest`; property test comparing reads before and after vacuum for every active snapshot |
| Visibility before durability | `visible_ts` advances only over a durable contiguous prefix; crash test asserts it |
| Forgotten cursors pin history forever | `weakref.finalize`, `cursor_idle_timeout`, oldest-snapshot metric |
| Hot keys (catalog counter, multikey flag) cause retry storms | Implicit retries with jittered backoff; measure in the stress test; move such counters out of shared keys if needed |
| Conflicts surface in unexpected places | Every conflict is `WriteConflict` (retryable); `run_transaction` documents what to retry |
| Reverse scans over versions get subtle | Model test covers reverse scans at random timestamps |
| A long M3 branch | One commit per step, each step green and reviewable on its own |
