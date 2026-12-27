# M5 design: reliability and operations

**Status:** built and tested (2026-12-18). Written as a design on 2026-12-15 from the code at the end of M4 (7e5aadc); section 13 says what turned out differently.

Read this with plan sections 6.8, 8.5, 8.14 and 8.16.

## 1. Goals and exit criteria

An application that keeps its data in Senorita for years needs more than a correct engine. It needs copies that can be restored, a way back after a mistake, warning before a disk fills up or a page rots, and something to look at when it is slow.

**Exit criteria:**

1. Restore drills run in CI: a backup taken while writes go on is restored and compared record by record, for full and incremental backups, encrypted or not, and for a chosen moment in between.
2. Damaged-file tests: whatever page is damaged, `repair()` or `salvage()` brings back every record that the damage did not touch.
3. Crashes at every moment of a compaction, a backup or the creation of a cluster lose nothing.
4. A soak test with kills, backups, key changes and compactions keeps its invariants, and memory and files stop growing.

**Deferred, like the benchmarks and the long fuzzing run:** the 24-hour soak run. M5 runs the same program for minutes; the long run follows after v1.0 with the review of the whole library.

**Out of scope:** the CLI (M8+), replication, OpenTelemetry tracing, quotas, binary and CSV dumps, and opening a cluster read-only while another process writes to it.

## 2. Decisions

| Question | Decision |
|---|---|
| Backup format | A folder with a manifest. A full backup holds the data file, so restoring is copying |
| How a backup is consistent | Pages are copied as they are, plus the log from the last checkpoint to the end. Recovery makes them one state, as after a crash. Writers never wait |
| Incremental | Pages changed since the checkpoint of the backup it builds on |
| Point in time | An archive of the log in another folder, at most about a second behind |
| Repair or salvage | `repair()` never loses data and works on the open cluster. `salvage()` never changes the damaged cluster: it writes what it can read into a new one |
| Compaction | Moves pages from the end of the file into gaps, a few at a time, then cuts the file |
| Damage or a full disk | The cluster goes read-only and says why. A full disk ends by itself, damage needs a person |
| TTL | A property of an index, as in MongoDB. Expired records are hidden at once and deleted soon after |
| File format | Still version 3. New facts go into bytes that were reserved and zero |

## 3. Groundwork in the engine

- **When a commit happened:** root slot 2 holds the time of the last commit (µs since 1970, never going back). Root slots travel in every commit record already, so the log now tells when each commit happened, without a change of format.
- **History id:** 16 random bytes in the meta page. A restored cluster gets new ones, so its backups and log archive are never mixed up with those of the original.
- **Owner of a page:** the header of every B+tree and overflow page names its tree. Salvage can then use a leaf whose parents are gone. Pages of older clusters get it when they are next written.
- **Creating a cluster is atomic:** it is built as `data.sdb.new` and renamed at the end. Until now, a crash at the wrong moment left a file that could neither be opened nor created again.
- **A failed sync of the data file is fatal,** as it already is for the log. The pages count as written after such a failure, so a second attempt would "succeed", and the log that could repair them would be deleted. Now no checkpoint runs any more until the cluster is opened again, which repairs it from the log.
- **A checkpoint that fails does not fail the commit** that happened to start it: the commit is durable. The failure shows in the health and the log.
- **Checkpoints by time:** every `checkpoint_interval` (5 minutes) if there were commits, not only every 1 GiB of log.
- **Reading works while the disk is full:** a changed page that cannot be written stays in the cache, and an unchanged one makes room instead.

## 4. Backups

```python
cluster.backup("D:/backups/monday")  # full
cluster.backup("D:/backups/monday-noon", incremental=True)  # what changed since
senorita.restore("D:/backups/monday-noon", "D:/data/shop")  # finds monday by itself
```

### 4.1 Why copying a file in use works

At any moment, the data file plus the log since the last checkpoint *C* recovers to every durable commit: that is what a crash leaves behind. A backup makes such a pair on purpose:

1. Checkpoint, note the meta page written then, and **hold** the log: no segment from *C* on is deleted until the backup is done.
2. Copy every page that existed at *C*, in any order, while writes go on. A page written in the meantime is newer than *C* or even half old, half new. That does no harm, because every change after *C* is in the log as a whole page. (Since M6, the first change of each page after *C* is; later ones are its changed bytes, applied on top of that whole page: M6 design, step 7.)
3. Make the log durable up to its end *E* and copy it from *C* to *E*. Every copied page is older than *E* (the write-ahead rule).

Restoring replays the log, and the result is the state at *E*. Each page's checksum, and its tag if the cluster is encrypted, is checked while it is copied. A damaged page stops the backup: a damaged backup that looks fine is worse than none.

### 4.2 Incremental backups

Every page stores the position in the log of its last change. An incremental backup copies the pages changed since the **checkpoint** of the backup it builds on, not since its end: that one's copy of a page may be half written if the page changed in between. With `incremental=True`, the newest backup of the same history in the same parent folder is the base. If there is none, or the last full one is older than `full_every` (7 days), the backup is full.

### 4.3 Files

```
<backup>/BACKUP.json     written last: without it, the backup is incomplete
         data.sdb        full: the data file
         pages.sdb       incremental: page numbers and pages
         wal/*.wal       the log from C to E
         KEYS, KEYS.bak  of an encrypted cluster
```

The manifest has an id, the base's id, the history, log positions, the last commit and its time, and the size and SHA-256 of every file. Backups find their base by id, so folders may be renamed or moved together.

**Encrypted clusters** are copied as they are, so the backup is encrypted with the same keys. `backup(..., encryption=Encryption("passphrase", ...))` lets something else open the copy, for example on another machine. A key change during the backup is no problem: the copied key file holds the keys from before and after.

### 4.4 A point in time

With `[backup] wal_archive = "D:/archive"`, new log goes to `<archive>/<history>/` about every half second, and no segment is deleted before it is there. If the archive cannot be written, the log stays, the health says so, and it goes on later.

```python
senorita.restore(
    "D:/backups", "D:/data/shop", archive="D:/archive", until="2026-12-20T10:15:00+05:30"
)
```

Given a folder of backups, `restore` takes the newest one that is old enough. The replay stops before the first commit after `until`. After a change of the data key, only backups taken after it can be brought further forward: the archive does not hold keys.

### 4.5 Looking after backups

- **`verify_backup(path)`** compares every file with the manifest, for the whole chain. With `drill=True` it restores into a temporary folder and checks the result.
- **`list_backups(folder)`** shows what is there, incomplete ones included.
- **`prune_backups(folder, daily=7, weekly=4, monthly=12)`** keeps the newest backup of each of the last days, weeks and months, and whatever those build on. It also trims the archive.

## 5. Integrity

### 5.1 `check()`

Today it verifies the structure of every tree and raises on damage. New:

- **The catalog** is compared with the trees that exist.
- **`deep=True`** also reads every page from the disk, accounts for every page (used once, or free), and compares every index with the records.
- **`strict=False`** returns the problems instead of raising.

### 5.2 Scrubbing

In the background, every page is read from the disk once per `scrub_interval` (7 days), because a page that nobody reads can rot unnoticed while the last good backup expires. A damaged page that is still in the cache is written again. Otherwise the cluster reports it and goes read-only.

### 5.3 `repair()`

Fixes what can be fixed without losing anything:

- An index that is damaged, or disagrees with its records, is built again from them.
- Lost or damaged free space is found again by a compaction (section 6).
- A dropped tree that is damaged is given up instead of keeping vacuum from ever finishing.

A damaged page that holds records cannot be repaired this way. The report says so and names the ways out: restore a backup, or salvage.

### 5.4 `salvage()`

```python
report = senorita.salvage("D:/data/shop", "D:/data/rescued")
```

1. Read every valid record of the log, also behind damaged ones: the position in the file says where a record may start.
2. Take the newest valid copy of each page, from the file or the log.
3. Sort the leaves by tree, with the owner in the page header. For pages without one, walk down from the roots as far as possible.
4. Give out each key's newest version. Python reads the catalog the same way, creates the collections in a new cluster, fills them and builds the indexes.

Records whose collection's name is lost go to the database `salvaged`. The report counts what was rescued and what was not.

## 6. Compaction

Vacuum frees pages for reuse, but the file never gets smaller. `cluster.compact()` does, while the cluster is in use:

1. **Learn** which pages are in use, by walking all trees a little at a time. Allocating and freeing keep the map right in between, so at the end it is exact. Pages that were lost count as free.
2. **Switch** from the free list on the disk to the map. A flag in root slot 3 says that the list is gone. After a crash, the pages that were free are only lost, not damaged, and the compaction starts again by itself.
3. **Move** pages from behind the new end of the file into gaps in front of it, with their parent's pointer, their neighbours' links or their chain. Each move is complete in itself, so a step can stop anywhere.
4. **Cut:** the page count goes down, what is still free goes into a new list, and the next checkpoint shortens the file (not while a backup copies it).

A linked free list would have to be read page by page, and the more garbage there is, the longer that takes. The walk costs as much as the data that remains.

## 7. Health

`cluster.health()` says `ok` or `read-only`, why and since when. While read-only, writes raise `ReadOnlyError`, and reads go on.

| Cause | Ends |
|---|---|
| Less than `min_free_space` (256 MiB) on the disk, or a write that found it full | By itself, once there is room again |
| Damage, found by a read or by scrubbing | `repair()` that fixes it, or `resume_writes()` by somebody who knows why |
| A failed sync | When the cluster is opened again |

The space is checked before the disk is full, so that a checkpoint still fits.

## 8. TTL

```python
sessions.create_index("last_seen", expire_after="30m")
```

- **A record expires** when its date field is `expire_after` old. Without a date there it never does; in an array, the earliest counts.
- **Hidden at once:** every query, count, update and export leaves expired records out, so expiry is exact. Inside a transaction, the time is that of its start.
- **Deleted soon:** the maintenance thread removes them in small transactions, every few seconds.
- **In nobody's way:** an insert may reuse the `_id` or unique value of an expired record.
- `set_expire_after(name, ...)` changes or ends it.

## 9. Seeing what happens

- **`cluster.metrics()`:** count, errors and latency (p50 to p99.9) per operation, commits and conflicts, cache, log, syncs, checkpoints, file and free space, oldest snapshot, TTL, scrubbing, archive and health. **`metrics_text()`** is the same for Prometheus.
- **Logs** go through `logging` under `senorita`, with structured fields. `senorita.JsonFormatter` writes one JSON object per line. `senorita.request_id` is a context variable that ends up in every line.
- **Slow operations** (`slow_query_threshold`, 100 ms) go to `senorita.slow` with the plan, what it examined, and the shape of the filter: fields and operators, but no values, as M4 decided. `redact_literals = false` shows values.
- **`cluster.doctor()`** looks at the deployment: free space, permissions of the folder, cloud-synced and network folders, the clock, encryption and recovery key, age of the last backup, the archive, unused space, relaxed durability and slow syncs.

## 10. Migrations

```python
cluster["shop"].migrate(
    [
        Migration(1, "unique e-mail", lambda db: db["users"].create_index("email", unique=True)),
        Migration(2, "status of old orders", set_status, transaction=True),
    ]
)
```

Each version runs once, in order, and is recorded in the catalog with its name and time. With `transaction=True` the change and the record commit together. Otherwise (indexes cannot be built in a transaction) a crash in between runs it again, so it must allow that. A version that was applied but is missing from the list, or has another name, is an error: the code and the data have parted ways.

## 11. Steps

Written as a whole, then tested once, as agreed on 2026-12-15.

1. **Groundwork** (section 3) and latency histograms in Rust.
2. **Backup, restore, archive:** holds on the log, copying pages, restoring up to a moment; manifests, chains, verifying and pruning in Python.
3. **Integrity:** scrubbing, page accounting, deep check, repair, salvage.
4. **Compaction:** the page map, moving pages, cutting the file.
5. **Health** and the read-only state.
6. **TTL.**
7. **Observability** and `doctor()`.
8. **Migrations,** the async counterparts, the soak program and an operations guide.

**Tests besides the usual ones:** backups during random writes compared with a model; every `until` between two backups; crashes at every moment of a compaction and of creating a cluster; each page of a cluster damaged in turn, then repaired or salvaged; a disk that fills up and empties again.

## 12. Risks

| Risk | Answer |
|---|---|
| A backup that cannot be restored | Checksums while copying, `verify_backup`, drills in the tests and in the guide |
| Compaction moves a page and loses a pointer to it | Each move is one log transaction. The tests check the whole structure and account for every page after random moves, writes and crashes |
| Going read-only hits a healthy application | Only for damage, a failed sync or a nearly full disk. The message says what to do, and `resume_writes()` overrides it |
| A wrong clock makes TTL delete records | As in every database with TTL. `doctor()` compares the clock with the last commit |
| Checkpoints by time cause pauses, because they hold up commits | Little has changed after 5 minutes. Checkpoints that do not hold up commits are on the M6 list |
| The archive fills its disk | `prune_backups` trims it, and the guide explains how much to expect |

## 13. As built

What turned out differently, and why:

- **An older copy of the files, put back by hand** (section 4). It has the history id of the original, so its later backups and log would have been mixed up with those of the future it came from, without any error. Now a cluster notes the backups that it took, and an incremental one builds only on those. When the archive starts, it compares its last segment with the log: if they differ, the cluster gets a new history, and the archive a new folder.
- **The archive heals itself.** If somebody deletes its newest segment, that segment is copied again. The first version waited for ever, while the log piled up.
- **`restore()` says whether it got to the moment asked for** (`reached`). If the log ends before `until`, commits may be missing, and only the caller can judge that.
- **`list_backups()` leaves out** backups that are incomplete or whose manifest is damaged, with a warning in the log. One bad folder must not get in the way of the others.
- **Closing a cluster does not fail** because its last checkpoint did. The log has everything, so nothing is lost, and the next start replays it. It still fails if the log itself cannot be made durable.
- **Health has a third status,** `degraded`: everything works, but a checkpoint, the archive or the upkeep fails.
- **A full disk also starts a checkpoint,** because the log that it deletes may be what fills the disk.
- **Upkeep runs as separate jobs.** One that fails is logged once, and tried again after longer and longer pauses, while the others go on.
- **Salvage keeps the applied migrations and the settings file.** Without the first, the next start of the program would apply every migration again.
- **An `up` in a migration can be an `async def`.** It gets the async database. Both kinds can be in one list.

Found by the first test run, which came after all of it was written (section 11):

- **A vacuum step stays within its pages.** It looked at its page budget only between chunks of 256 versions, and one chunk can change more pages than the cache holds. Such a step failed, and the next one failed the same way, so vacuum never finished on a small cache. Now the budget is checked before every removal, and the versions of a key go oldest first: until the newest of them goes, it hides the others, so a step can stop anywhere.
- **Salvage and the log.** A damaged end of a segment counts as a gap if a newer segment exists, because a segment is begun only once the one before is complete; so does a segment missing between two others. A damaged end of the newest segment cannot be told from a commit that a crash cut off, so the report mentions it apart. The page size can also come from the images in the log: a cluster whose data file is lost can be salvaged from its log.
- **Salvage and the versions of a key.** The newer versions of a key come before its older ones, and may be on the leaf before. If that leaf is damaged, the first key of the next one comes back with the newest version that is left, and the report names it as unsure (`SalvageReport.unsure`, with its `_id` in the notes). Leaving it out would lose a record that the damage did not touch, which is the usual case; bringing it back silently could bring back an older value.
- **`check(deep=True)` does not account for the free space while a tree is damaged.** Its pages cannot all be found, so the damaged page was also reported as damaged free space, and `repair()` gave up the free list for nothing. (Since M7, the list itself is still checked then: M7 design, step 8, point 110.)
- **`doctor()` and the archive.** The log that the archive does not have yet is kept until it is there, so it counts as archived: right after writes, the archive is behind, not missing anything. What is archived must reach that log, though: a gap between the two is reported now.

Found by the soak program, after seven minutes:

- **A delete could leave an inner node of a B+tree without a separator** (since M1). When the two children of an inner node with one separator merged, the node was left with a single child, and if its neighbour was too full to merge with, it stayed that way. Reading through it works, but `check()` rightly calls it damage, so the cluster went read-only. Such a node now takes the nearest child of its neighbour, through the parent, whose separator changes: if the new one is longer and no longer fits, the parent splits. A test that checks the whole tree after every delete found it at once; a tree built by hand covers the split of the parent, which is too rare to come up at random. The soak program now leaves the key of its cluster next to the files, so that a failed run can be looked at.
