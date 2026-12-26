"""A mixed workload that goes on for as long as you like (M5 design, exit
criterion 4).

    python tests/soak.py --minutes 10
    python tests/soak.py --minutes 1440 --dir D:/soak

A worker process uses one encrypted cluster from several threads and from the
tasks of an event loop, as an application would: writes, transactions, also as
decorated functions, records that expire, and readers that are given up. And
meanwhile backups, compactions, key changes, and collections that come and go.
It tells this process what was acknowledged. This process kills it at random
moments, or lets it end, and then compares:

* Every acknowledged write is there. Of each writer, at most the one write that
  was under way may have happened, too.
* Transfers between accounts never change the sum.
* Every page, tree and index is intact.
* The newest backup, and a random moment since then, can be restored.
* The data file and the memory of the worker do not grow without end.

It stops at the first thing that is wrong, and leaves the files as they are.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import datetime as dt
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import senorita
from senorita._client import cluster as _cluster

MIB = 2**20
THREADS = 4
TASKS = 4
WRITERS = THREADS + TASKS
KEYS = 400  # per writer
ACCOUNTS = 60
BALANCE = 1000
ENCRYPTION = senorita.Encryption("env")


def settings(folder: Path) -> dict[str, Any]:
    return {
        "path": folder / "cluster",
        "create": True,
        "encryption": ENCRYPTION,
        "page_size": 4096,
        "cache_size": "8MiB",
        "wal_segment_size": "1MiB",
        "checkpoint_wal_size": "8MiB",
        "checkpoint_interval": "5s",
        "scrub_interval": "60s",
        "min_free_space": "64MiB",
        "wal_archive": str(folder / "archive"),
    }


def open_at(folder: Path) -> senorita.Cluster:
    # On a busy computer, it can take a while until a worker that was killed is gone.
    _cluster._PATIENCE = 30
    return senorita.open_cluster(**settings(folder))


async def open_both_ways(folder: Path) -> senorita.AsyncCluster:
    return await senorita.open_async(**settings(folder))


# --- the worker ---------------------------------------------------------------------------------


def memory() -> int:
    """Bytes that this process holds."""

    class Counters(ctypes.Structure):
        _fields_ = [
            ("cb", ctypes.c_uint32),
            ("PageFaultCount", ctypes.c_uint32),
            *((f"size{n}", ctypes.c_size_t) for n in range(8)),
            ("PrivateUsage", ctypes.c_size_t),
        ]

    counters = Counters()
    counters.cb = ctypes.sizeof(counters)
    process = ctypes.WinDLL("kernel32").GetCurrentProcess
    process.restype = ctypes.c_void_p
    get = ctypes.WinDLL("psapi").GetProcessMemoryInfo
    if not get(ctypes.c_void_p(process()), ctypes.byref(counters), counters.cb):
        raise ctypes.WinError()
    return int(counters.PrivateUsage)


class Worker:
    def __init__(self, folder: Path, seed: int, seconds: float) -> None:
        self.folder = folder
        self.seed = seed
        self.end = time.monotonic() + seconds
        self.awaited = asyncio.run(open_both_ways(folder))
        self.cluster = self.awaited.sync
        self.db = self.cluster["soak"]
        self._out = threading.Lock()

    def say(self, *words: object) -> None:
        with self._out:
            sys.stdout.write(" ".join(map(str, words)) + "\n")
            sys.stdout.flush()

    def run(self) -> None:
        jobs: list[Callable[[], None]] = [
            *(lambda n=n: self.write(n) for n in range(THREADS)),  # type: ignore[misc]
            lambda: asyncio.run(self.tasks()),
            self.administer,
            self.read,
        ]
        threads = [threading.Thread(target=self.guarded, args=(job,)) for job in jobs]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        health = self.cluster.health()
        if health["status"] != "ok" or self.cluster._maintenance.failures:
            raise AssertionError(f"not healthy: {health}")
        self.cluster.close()
        self.say("END")

    def guarded(self, job: Callable[[], None]) -> None:
        try:
            job()
        except BaseException:
            traceback.print_exc()
            os._exit(1)  # the parent must not wait for a worker that does half its work

    def steps(
        self, me: int, rng: random.Random
    ) -> Iterator[tuple[str, int, dict[str, Any] | None]]:
        """What a writer does, until the time is over: the key, the number of the write,
        and the record. ``None``: it is deleted."""
        last = self.db["records"].find_one({"w": me}, sort=("n", -1))
        n = max(0 if last is None else last["n"], self.seed * 1_000_000)
        while time.monotonic() < self.end:
            n += 1
            key = f"{me}-{rng.randrange(KEYS)}"
            if rng.random() < 0.25:
                yield key, n, None
                continue
            record = {
                "_id": key,
                "w": me,
                "n": n,
                "u": f"unique {key}",
                "tags": [f"t{rng.randrange(9)}" for _ in range(rng.randrange(4))],
                "text": "x" * rng.choice([10, 200, 900, 6000]),
            }
            yield key, n, record

    def write(self, me: int) -> None:
        rng = random.Random(self.seed * 100 + me)
        records, sessions = self.db["records"], self.db["sessions"]
        db = self.db

        @db.accounts.update
        def give(account: Any, amount: int) -> None:
            account.balance += amount

        @db.transaction
        def transfer(a: int, b: int, amount: int) -> None:
            give(a, -amount)
            give(b, amount)

        for key, n, record in self.steps(me, rng):
            if record is None:
                records.delete_one({"_id": key})
            else:
                records.replace_one({"_id": key}, record, upsert=True)
            self.say("PUT" if record else "DEL", me, key, n)
            if rng.random() < 0.2:
                self.cluster.run_transaction(self.transfer, rng, max_retries=1000)
            if rng.random() < 0.2:
                transfer(*rng.sample(range(ACCOUNTS), 2), rng.randrange(1, 20))
            if rng.random() < 0.3:
                sessions.insert_one({"at": dt.datetime.now(dt.UTC), "x": "y" * 300})

    async def tasks(self) -> None:
        """The same in the tasks of one event loop."""
        async with asyncio.TaskGroup() as group:
            for me in range(THREADS, WRITERS):
                group.create_task(self.write_as_a_task(me))
            group.create_task(self.give_up())

    async def write_as_a_task(self, me: int) -> None:
        rng = random.Random(self.seed * 100 + me)
        db = self.awaited["soak"]

        @db.accounts.update
        def give(account: Any, amount: int) -> None:
            account.balance += amount

        @db.transaction
        async def transfer(a: int, b: int, amount: int) -> None:
            await give(a, -amount)
            await give(b, amount)

        for key, n, record in self.steps(me, rng):
            if record is None:
                await db["records"].delete_one({"_id": key})
            else:
                await db["records"].replace_one({"_id": key}, record, upsert=True)
            self.say("PUT" if record else "DEL", me, key, n)
            if rng.random() < 0.4:
                await transfer(*rng.sample(range(ACCOUNTS), 2), rng.randrange(1, 20))

    async def give_up(self) -> None:
        """Readers that nobody waits for any more, as when a browser goes away."""
        rng = random.Random(self.seed + 2)
        while time.monotonic() < self.end:
            seen = []
            try:
                async with asyncio.timeout(rng.random() * 0.1):
                    async for record in self.awaited["soak"]["records"].find():
                        seen.append(record["_id"])
            except TimeoutError:
                pass
            if len(set(seen)) != len(seen):
                raise AssertionError("a record was found twice")
            await asyncio.sleep(0.05)

    def transfer(self, txn: senorita.Transaction, rng: random.Random) -> None:
        accounts = txn["soak"]["accounts"]
        a, b = rng.sample(range(ACCOUNTS), 2)
        amount = rng.randrange(1, 20)
        accounts.update_one({"_id": a}, {"$inc": {"balance": -amount}})
        accounts.update_one({"_id": b}, {"$inc": {"balance": amount}})

    def read(self) -> None:
        rng = random.Random(self.seed)
        while time.monotonic() < self.end:
            total = sum(doc["balance"] for doc in self.db["accounts"].find())
            if total != ACCOUNTS * BALANCE:
                raise AssertionError(f"the accounts have {total}")
            found = self.db["records"].find({"tags": f"t{rng.randrange(9)}"}).to_list()
            if len({doc["_id"] for doc in found}) != len(found):
                raise AssertionError("a record was found twice")
            self.say("MEM", memory())
            time.sleep(0.2)

    def administer(self) -> None:
        rng = random.Random(self.seed + 1)
        jobs = [self.backup, self.backup, self.compact, self.rotate, self.check, self.churn]
        while time.monotonic() < self.end:
            time.sleep(rng.random())
            job = rng.choice(jobs)
            start = time.monotonic()
            job()
            self.say("DID", job.__name__, f"{time.monotonic() - start:.2f}")

    def backup(self) -> None:
        name = f"{time.time_ns()}"
        self.cluster.backup(self.folder / "backups" / name, incremental=True, full_every="60s")

    def compact(self) -> None:
        self.cluster.compact()

    def rotate(self) -> None:
        # Said before, not after: a kill can come once the new key is in use,
        # and then no older backup may be brought forward past it.
        self.say("ROTATE")
        self.cluster.encryption.rotate_data_key()

    def check(self) -> None:
        self.cluster.check(deep=True)

    def churn(self) -> None:
        """A collection that comes and goes, and an index."""
        for old in self.db.list_collections():
            if old.startswith("temp"):
                self.db[old].drop()
        temp = self.db[f"temp{time.time_ns()}"]
        temp.insert_many([{"n": n, "x": "y" * 500} for n in range(800)])
        temp.create_index("n")
        self.db["records"].create_index("text_length")
        self.db["records"].drop_index("text_length_1")


# --- the parent -----------------------------------------------------------------------------------


@dataclass
class Soak:
    folder: Path
    rng: random.Random
    #: What was acknowledged: the number of each record's last write.
    model: dict[str, int] = field(default_factory=dict)
    done: Counter[str] = field(default_factory=Counter)
    sizes: list[int] = field(default_factory=list)
    memory: list[int] = field(default_factory=list)  # at most, per round
    rotated: float = 0.0

    def prepare(self) -> None:
        with open_at(self.folder) as cluster:
            db = cluster["soak"]
            db["accounts"].insert_many([{"_id": i, "balance": BALANCE} for i in range(ACCOUNTS)])
            db["records"].create_index("u", unique=True)
            db["records"].create_index("tags")
            db["records"].create_index([("w", 1), ("n", -1)])
            db["sessions"].create_index("at", expire_after="2s")

    def round(self, number: int, seconds: float) -> None:
        """Run the worker, usually until it is killed, and look at what it left."""
        command = [sys.executable, __file__, "--worker", str(self.folder), str(number)]
        kill = self.rng.random() < 0.8
        with subprocess.Popen(
            [*command, str(seconds if not kill else 10 * seconds)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        ) as worker:
            assert worker.stdout is not None and worker.stderr is not None
            errors: list[str] = []
            reader = threading.Thread(target=lambda: errors.append(worker.stderr.read()))
            reader.start()
            if kill:
                timer = threading.Timer(self.rng.uniform(1, seconds), worker.kill)
                timer.start()
            last = dict.fromkeys(range(WRITERS), 0)
            most = 0
            ended = False
            for line in worker.stdout:
                if not line.endswith("\n"):
                    break  # killed in the middle of a line
                what, *words = line.split()
                if what in ("PUT", "DEL"):
                    me, key, n = int(words[0]), words[1], int(words[2])
                    last[me] = n
                    self.model[key] = n if what == "PUT" else -n
                    self.done["writes"] += 1
                elif what == "MEM":
                    most = max(most, int(words[0]))
                elif what == "ROTATE":
                    self.rotated = time.time()
                elif what == "DID":
                    self.done[words[0]] += 1
                elif what == "END":
                    ended = True
            if kill:
                timer.cancel()
            worker.wait()
            reader.join()
        if not kill and not ended:
            raise AssertionError(f"the worker failed:\n{errors[0]}")
        if errors[0] and "Traceback" in errors[0]:
            raise AssertionError(f"the worker failed:\n{errors[0]}")
        self.done["kills" if kill else "normal ends"] += 1
        if most:
            self.memory.append(most)
        self.compare(last)

    def compare(self, last: dict[int, int]) -> None:
        with open_at(self.folder) as cluster:
            assert cluster.check(deep=True)["ok"]
            db = cluster["soak"]
            self.accounts(db)
            found = {doc["_id"]: doc for doc in db["records"].find({}, {"_id": 1, "w": 1, "n": 1})}
            for me in range(WRITERS):
                odd = []
                for key in (f"{me}-{k}" for k in range(KEYS)):
                    want = max(self.model.get(key, 0), 0)
                    got = found[key]["n"] if key in found else 0
                    if want != got:
                        # The one write that was under way when it was killed.
                        assert got in (0, last[me] + 1) or last[me] == 0, (key, want, got, last)
                        odd.append(key)
                        self.model[key] = got
                assert len(odd) <= 1, f"writer {me}: {odd}"
            cluster.compact()
            self.sizes.append((self.folder / "cluster" / "data.sdb").stat().st_size)

    def accounts(self, db: senorita.Database) -> None:
        balances = [doc["balance"] for doc in db["accounts"].find()]
        assert (len(balances), sum(balances)) == (ACCOUNTS, ACCOUNTS * BALANCE), balances

    def restore(self) -> None:
        """Restore the newest backup, and a moment after it."""
        folder, archive = self.folder / "backups", self.folder / "archive"
        backups = senorita.list_backups(folder)
        if not backups:
            return
        newest = backups[-1]
        senorita.verify_backup(newest.path)
        moments: list[dt.datetime | None] = [None]
        if self.rotated < newest.created.timestamp() and newest.last_commit is not None:
            # (The archive does not hold the keys that came later.)
            age = dt.datetime.now(dt.UTC) - newest.last_commit
            moments.append(newest.last_commit + age * self.rng.random())
        for moment in moments:
            target = self.folder / "restored"
            senorita.restore(
                newest.path,
                target,
                encryption=ENCRYPTION,
                archive=None if moment is None else archive,
                until=moment,
            )
            with senorita.open_cluster(target, encryption=ENCRYPTION, page_size=4096) as cluster:
                self.accounts(cluster["soak"])
            shutil.rmtree(target)
            self.done["restores"] += 1
        gone = senorita.prune_backups(folder, daily=1, weekly=0, monthly=0, archive=archive)
        self.done["pruned"] += len(gone)

    def growth(self) -> None:
        """The live data is bounded, so the file and the memory must be, too."""
        bound = WRITERS * KEYS * 4 * 4096 + 8 * MIB
        assert max(self.sizes) < bound, self.sizes
        quarter = len(self.memory) // 4
        if quarter >= 4:
            early = sorted(self.memory[:quarter])[quarter // 2]
            late = sorted(self.memory[-quarter:])[quarter // 2]
            assert late < early * 1.5 + 64 * MIB, self.memory

    def run(self, minutes: float, seconds: float) -> None:
        end = time.monotonic() + minutes * 60
        self.prepare()
        number = 0
        while number == 0 or time.monotonic() < end:
            number += 1
            self.round(number, seconds)
            self.restore()
            print(
                f"round {number}: {dict(self.done)}, data {self.sizes[-1] / MIB:.1f} MiB, "
                f"memory {(self.memory or [0])[-1] / MIB:.0f} MiB",
                flush=True,
            )
        self.growth()


def main() -> Any:
    if sys.argv[1:2] == ["--worker"]:
        Worker(Path(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])).run()
        return
    parser = argparse.ArgumentParser(description="Use and kill a cluster again and again.")
    parser.add_argument("--minutes", type=float, default=5)
    parser.add_argument("--seconds", type=float, default=10, help="at most, per round")
    parser.add_argument("--dir", type=Path, default=None, help="an empty folder to work in")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    seed = args.seed if args.seed is not None else random.randrange(10**6)
    key = os.environ.setdefault("SENORITA_MASTER_KEY", senorita.generate_key())
    folder = args.dir or Path(tempfile.mkdtemp(prefix="senorita-soak-"))
    # When something is wrong, the files stay for a look, and that needs the key.
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "master-key.txt").write_text(key + "\n", encoding="utf-8")
    print(f"seed {seed}, in {folder}", flush=True)
    soak = Soak(folder, random.Random(seed))
    soak.run(args.minutes, args.seconds)
    print(f"all is well: {dict(soak.done)}")
    if args.dir is None:
        shutil.rmtree(folder)


if __name__ == "__main__":
    main()
