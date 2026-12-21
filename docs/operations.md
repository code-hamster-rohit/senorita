# Operations guide

How to run an application that keeps its data in Senorita: where to put the files, how to back them up and get them back, what to watch, and what to do when something is wrong.

Everything here is a Python call, because the application itself owns the cluster: only one process can have it open. A script that runs beside the application gets `ClusterLockedError`. Let the application do its own backups and checks, as shown below. Restoring, verifying and pruning backups do not need the cluster, so any script can do those.

## 1. Checklist

- [ ] The data folder is on a local disk, not on a network drive and not in a folder that OneDrive, Dropbox or a similar service syncs.
- [ ] One process opens the cluster: one `uvicorn` worker, not several.
- [ ] The application runs under an account of its own, and only that account, the system and administrators can read the folder.
- [ ] Backups run on a schedule, to another disk. The log archive (`wal_archive`) is on another disk, too.
- [ ] A restore drill has worked, and runs again every week.
- [ ] The cluster is encrypted, and its recovery key is kept somewhere else.
- [ ] Something watches `health()`, and the log file is kept.
- [ ] `cluster.doctor()` finds no problems and no warnings.

`doctor()` checks most of this list by itself. Run it once after every deployment:

```python
for finding in cluster.doctor():
    print(finding)
```

```
[warning] backups: there was never a backup: cluster.backup(folder)
[advice] log archive: off: if the disk breaks, all that was written since the last backup is lost. ...
[ok] health: the cluster can be read and written
[ok] disk space: 183211 MiB are free, and the cluster has 412 MiB
```

## 2. Setting up

### Installing

On the server, install the wheel of a release. A release's wheels are built with profile-guided optimisation, so reads, inserts and scans run 6–9% faster than with a plain build, and each was tested on its processor and Python before it was published. [releases.md](releases.md) says how to download a release, check its files and pick the wheel. Copy the checked wheel to the server, and `pip install` that file there.

To build such a wheel yourself, from a commit between releases for instance, build it on a development machine (see the readme's development setup), with the Python version that the server runs:

```
rustup component add llvm-tools     # once
python benchmarks/pgo.py --test     # builds dist/senorita-<version>-<tags>.whl and tests it
```

Then, on the server, `pip install` that file.

### The folder

Let Senorita create it. A new folder is readable by the account that creates it, the system and administrators only. For an existing one, look at what `doctor()` says about `permissions`.

A virus scanner that looks at every write makes commits slow, and can hold files open at the wrong moment. Exclude the data folder, the archive and the backup folder from real-time scanning.

### Settings

`senorita.toml` in the data folder holds the settings. These matter most here:

```toml
[storage]
cache_size = "1GiB"           # as much of the data as you can afford to keep in memory
min_free_space = "1GiB"       # with less than this left on the disk, writing stops before it is too late

[backup]
wal_archive = "E:/archive"    # a copy of the log, about half a second behind

[observability]
slow_query_threshold = "100ms"
```

### In a FastAPI application

```python
import asyncio
import contextlib
import datetime as dt
import logging
from pathlib import Path

import senorita
from fastapi import FastAPI, Request, Response

BACKUPS = Path("E:/backups/shop")


async def back_up_every_hour(cluster: senorita.AsyncCluster) -> None:
    while True:
        await asyncio.sleep(3600)
        name = f"{dt.datetime.now():%Y-%m-%d-%H%M}"
        try:
            # Full once a week, otherwise only what changed.
            await cluster.backup(BACKUPS / name, incremental=True)
            await asyncio.to_thread(senorita.prune_backups, BACKUPS, archive="E:/archive")
        except Exception:
            logging.exception("the backup failed")


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    async with senorita.open_async("D:/data/shop", create=True) as cluster:
        app.state.cluster = cluster
        await cluster["shop"].migrate(MIGRATIONS)
        backups = asyncio.create_task(back_up_every_hour(cluster))
        yield
        backups.cancel()


app = FastAPI(lifespan=lifespan)


@app.middleware("http")
async def mark(request: Request, call_next):
    senorita.request_id.set(request.headers.get("x-request-id"))  # shows in every log line
    return await call_next(request)


@app.get("/health")
async def health(request: Request, response: Response):
    health = await request.app.state.cluster.health()
    if health["read_only"]:
        response.status_code = 503
    return {"status": health["status"]}


@app.get("/metrics")
async def metrics(request: Request):
    text = await request.app.state.cluster.metrics_text()
    return Response(text, media_type="text/plain; version=0.0.4")
```

Do not let the outside world reach `/metrics`. Show the details of `health()` only to administrators: they name folders.

Every call of the async API runs in one of the cluster's threads, so that the event loop never waits for the disk. Handing the call over and back costs about 0.13 ms on the benchmark machine when calls come one at a time, and about 0.03 ms each when 64 run at once, as under load. A read by `_id` itself takes about 0.012 ms. So an endpoint that makes several calls in a row can run faster as a plain `def` endpoint with the sync API: FastAPI runs it in a thread of its own, one hand-over for the whole request, and every call inside costs only what it does:

```python
@app.get("/orders/{order_id}")
def order(order_id: int, request: Request):
    orders = request.app.state.cluster.sync["shop"]["orders"]  # the AsyncCluster's Cluster
    return orders.find_one({"_id": order_id})
```

## 3. Backups

| | What it protects from | How much you lose |
|---|---|---|
| Backups | A broken disk, a damaged file, a mistake | What was written since the last one |
| Backups and `wal_archive` | The same | About half a second |

**Taking one** does not disturb the application. Writes go on meanwhile, and the backup holds the state at its end.

```python
cluster.backup("E:/backups/shop/2026-12-15")  # full
cluster.backup("E:/backups/shop/2026-12-15-12", incremental=True)  # what changed since
```

Keep all backups of a cluster in one parent folder: an incremental one needs those it builds on, and they are looked for next to it. `incremental=True` makes a full one by itself if there is nothing to build on, or once a week (`full_every`).

**The archive** is a copy of the log in another folder, set with `wal_archive`. Together with a backup, it can bring back any moment since then. It grows with every write, so prune it:

```python
senorita.prune_backups("E:/backups/shop", archive="E:/archive")
```

This keeps the newest backup of each of the last 7 days, 4 weeks and 12 months, what those build on, and the archive from the oldest backup on. `dry_run=True` only shows what would go. To find out how big the archive gets, look at `metrics()["log"]["written_bytes"]` after a normal day. The log holds each page whole the first time it changes after a checkpoint, and only the changed bytes after that, so it is still much more than the data that was written.

**Copies elsewhere.** A finished backup is an ordinary folder that never changes. Copy it to another building or a cloud storage with whatever you like. Copy only those with a `BACKUP.json`: without it, a backup is not complete. Of an encrypted cluster, the backup is encrypted, and opens with the same key.

**After a change of the data key** (`rotate_data_key()`), take a backup. The archive cannot bring older ones beyond the change.

### Is it any good?

```python
senorita.verify_backup("E:/backups/shop/2026-12-15-12")  # every file, against its checksum
senorita.verify_backup(
    "E:/backups/shop/2026-12-15-12", drill=True
)  # restore it and check everything
```

A backup that was never restored is only a hope. Run the drill every week. It needs as much room in the temporary folder as the cluster has, and `encryption=` if it is encrypted. It does not need the application, so the Windows Task Scheduler can run it:

```python
"""drill.py: exits with an error if the newest backup cannot be restored."""

import senorita

newest = senorita.list_backups("E:/backups/shop")[-1]
senorita.verify_backup(newest.path, drill=True, encryption=senorita.Encryption("keyring"))
print(f"{newest.path} is good: {newest.last_commit}")
```

## 4. Getting it back

Restoring always makes a new folder, and never touches the old one or the backup.

1. Stop the application.
2. Restore next to the old data:

   ```python
   # The newest state there is
   senorita.restore("E:/backups/shop", "D:/data/shop-new", archive="E:/archive")

   # Or the moment before somebody deleted the orders
   senorita.restore(
       "E:/backups/shop",
       "D:/data/shop-new",
       archive="E:/archive",
       until="2026-12-15T10:14:00+05:30",
   )
   ```

3. Look at the result: `last_commit` is the last change in it. `reached` is `False` if the log ended before `until`: then later changes may be missing.
4. Rename the folders: `shop` to `shop-old`, `shop-new` to `shop`. Start the application.
5. Take a full backup. The restored cluster starts a new history, so its next backup is a full one anyway.
6. Delete `shop-old` when nobody needs it any more.

**On another machine,** a cluster that opens with the Windows keyring needs its recovery key:

```python
key = senorita.Encryption("keyring", recovery_key="ABCD-...")
senorita.restore("E:/backups/shop", "D:/data/shop", encryption=key)
```

**To get back only some records,** restore into a temporary folder, open both, and copy them. `export_ndjson()` and `import_ndjson(mode="replace")` help with many.

**Do not copy the files of a running cluster** with the Explorer or a file backup: the result is usually damaged. Of a stopped one, a copy is fine.

## 5. Watching it

### Health

`cluster.health()["status"]` is one of these:

| Status | Meaning | Do |
|---|---|---|
| `ok` | | |
| `degraded` | It works, but a checkpoint, the archive or the upkeep fails. `checkpoint_failure`, `archive_error` or `maintenance_error` says why | Look at it today |
| `read-only` | Reading works, every write raises `ReadOnlyError`. `cause`, `reason` and `advice` say more | Look at it now |

### Metrics

`cluster.metrics()` is a dict, and `metrics_text()` is the same for Prometheus. Worth an alert:

| Metric | When |
|---|---|
| `senorita_read_only` | It is 1 |
| `senorita_disk_free_bytes` | Less than a few times `min_free_space` |
| `senorita_archive_behind_bytes` | It keeps growing |
| `senorita_checkpoint_failures_total` | It grows |
| `senorita_damaged_pages_total` | It is more than 0 |
| `senorita_oldest_snapshot_seconds` | Minutes: something keeps a transaction or a cursor open |
| `senorita_log_sync_seconds`, p99 | Much more than usual: the disk is busy or failing |
| `senorita_operation_seconds`, p99 | Slower than your users should have it |
| `senorita_latch_wait_seconds`, max | Tens of milliseconds: something held the storage engine's latch that long, and reads and commits waited. `senorita_latch_held_seconds` says who: a commit, a checkpoint, vacuum, a compaction or re-encryption |

The age of the last backup is in `doctor()`. Ask it once a day, and tell somebody about everything that is a `problem` or a `warning`.

### Logs

Senorita logs with Python's `logging`, under `senorita`, and says nothing until you ask for it. Slow operations go to `senorita.slow`.

```python
import logging
from logging.handlers import RotatingFileHandler

import senorita

handler = RotatingFileHandler("D:/logs/shop.jsonl", maxBytes=50_000_000, backupCount=10)
handler.setFormatter(senorita.JsonFormatter())  # one JSON object per line
logging.basicConfig(level=logging.INFO, handlers=[handler])
```

A slow operation shows its plan and the *shape* of its filter, but no values:

```json
{"time": "2026-12-15T10:12:01.512Z", "level": "WARNING", "logger": "senorita.slow", "message": "slow find on shop.orders (COLLSCAN, 250000 records examined): 1210 ms", "request_id": "7f3a", "event": "slow operation", "operation": "find", "ms": 1210.4, "collection": "shop.orders", "plan": "COLLSCAN", "records_examined": 250000, "returned": 3, "filter": {"customer.email": "str"}}
```

`COLLSCAN` with many records examined and few returned means that an index is missing.

## 6. When something is wrong

### The cluster is read-only

| `cause` | What happened | What to do |
|---|---|---|
| `disk full` | Less than `min_free_space` is left | Make room. Writing starts again by itself |
| `damage` | A page or record failed its checksum | See below |
| `failed sync` | The disk did not confirm a write, so nothing more can be promised | Restart the application: opening recovers the cluster from its log. Then look at the disk |

### Something is damaged

Damage comes from a failing disk, a bad cable or memory, or a program that wrote to the files. Every page has a checksum, so Senorita notices. It never returns a damaged record as if it were good. In this order:

1. **Look:** `cluster.check(deep=True, strict=False)["problems"]` lists everything that is wrong.
2. **Repair:** `cluster.repair()` builds damaged indexes again and finds lost space. This loses nothing. If its `ok` is `True`, you are done.
3. **Restore** a backup with the archive, if records themselves are damaged. This is usually better than the next step, because it loses nothing but the last half second.
4. **Salvage** what can still be read, if there is no good backup:

   ```python
   report = senorita.salvage("D:/data/shop", "D:/data/shop-rescued")
   print(report.records, report.lost, report.unsure, report.damaged_pages, report.notes)
   ```

   This makes a new cluster and leaves the damaged one as it is. Compare the number of records, read the notes, and keep the old folder until you are sure. `unsure` counts records that came back but may be older than they were, because their newest version may have been on a damaged page; the notes give their `_id`s, so you can check them against another source.

Whatever helped: find out why it happened before you trust the disk again.

### The application does not start

| Error | Reason |
|---|---|
| `ClusterLockedError` | Another process has the cluster open: an old instance, a second worker, or a Python shell |
| `EncryptionKeyError` | The key is missing or wrong. With the keyring provider: another Windows account, or another machine. Use the recovery key |
| `CorruptionError` | The catalog or the log is damaged. Restore or salvage, as above |
| `IncompatibleFormatError` | A newer version of Senorita wrote the files |

After a crash or a power cut there is nothing to do: opening replays the log, and says in the log file how many commits it recovered.

## 7. Keeping it in shape

**The file does not get smaller by itself.** New records reuse the space of deleted ones, so it usually need not. After deleting a lot, for example once old data went to an archive, `cluster.compact()` shrinks it while the application runs. `doctor()` says when it is worth it.

**Records that should not stay for ever** can expire:

```python
sessions.create_index("last_seen", expire_after="30m")
```

They are hidden at that moment, and deleted a few seconds later. The time comes from the clock of the machine, so keep it right. `doctor()` notices if it was set back.

**Damage that nobody reads** is found by scrubbing: in the background, every page is read from the disk once a week (`scrub_interval`).

**Changes to the data that go with a new version** of the application belong into migrations. Run them at every start. Each one happens once, in order, and the database remembers it:

```python
from senorita import Migration


async def set_status(db):
    await db["orders"].update_many({"status": None}, {"$set": {"status": "new"}})


async def index_status(db):
    await db["orders"].create_index("status")


MIGRATIONS = [
    Migration(1, "status of old orders", set_status, transaction=True),
    Migration(2, "orders by status", index_status),
]
```

Never change or remove one that was applied. Add a new one instead.

**Before a new version of Senorita,** take a backup and keep it until you are sure.
