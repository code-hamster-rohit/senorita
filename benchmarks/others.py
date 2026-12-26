"""The other systems of ``bench.py --others``: MongoDB, LMDB and TinyDB.

Senorita does not need them, so they are no dependencies. In an environment of
its own::

    pip install pymongo lmdb tinydb

MongoDB also needs its server: ``bench.py --mongod <path of mongod.exe>`` starts
one on a free port of this computer, with its data in the benchmark's folder, and
stops it at the end. A system that is not installed is left out.

Each does the same work as well as it can. What it does not have is written by
hand, as a program that uses it would do: LMDB stores bytes under keys, so the
records are JSON, and the two indexes are trees that every write keeps up to date.
TinyDB has neither indexes nor durable writes, and one thread may use it.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import socket
import struct
import subprocess
from collections import defaultdict
from collections.abc import Iterable
from heapq import nlargest
from operator import itemgetter
from pathlib import Path
from typing import Any

Records = Iterable[dict[str, Any]]


def installed(name: str) -> Any:
    """The module ``name``, or ``None``."""
    try:
        return importlib.import_module(name)
    except ImportError:
        return None


# --- MongoDB ------------------------------------------------------------------------------


class MongoServer:
    """A ``mongod`` for the time of a benchmark."""

    #: The least that MongoDB takes, and four times Senorita's cache.
    CACHE_GB = 0.25

    def __init__(self, program: Path, folder: Path) -> None:
        folder.mkdir(parents=True)
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        self.process = subprocess.Popen(
            [
                *(str(program), "--dbpath", str(folder), "--port", str(port)),
                *("--bind_ip", "127.0.0.1", "--wiredTigerCacheSizeGB", str(self.CACHE_GB)),
                *("--logpath", str(folder / "mongod.log"), "--quiet"),
            ],
            stdout=subprocess.DEVNULL,
        )
        self.client = installed("pymongo").MongoClient(
            "127.0.0.1", port, serverSelectionTimeoutMS=60_000
        )
        try:
            self.version: str = self.client.server_info()["version"]
        except BaseException:
            self.process.kill()
            raise

    def close(self) -> None:
        errors = importlib.import_module("pymongo.errors")
        with contextlib.suppress(errors.PyMongoError):  # it ends, and does not answer
            self.client.admin.command("shutdown")
        self.client.close()
        try:
            self.process.wait(60)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


class MongoSystem:
    """``journal=True``: a write returns once it is in the journal on the disk, as
    with Senorita. Without, that follows within 100 ms, as in Senorita's relaxed mode."""

    def __init__(self, name: str, server: MongoServer, *, journal: bool) -> None:
        self.name = name
        self.client = server.client
        self.client.drop_database("bench")
        concern = installed("pymongo").WriteConcern(w=1, j=journal)
        self.coll = self.client["bench"].get_collection("people", write_concern=concern)

    def bulk_insert(self, records: list[dict[str, Any]]) -> None:
        self.coll.insert_many(records)

    def insert_one(self, record: dict[str, Any]) -> None:
        self.coll.insert_one(record)

    def worker(self) -> MongoSystem:
        return self

    def create_indexes(self) -> None:
        self.coll.create_index("city")
        self.coll.create_index("age")

    def get(self, rid: int) -> Any:
        return self.coll.find_one({"_id": rid})

    def increment(self, rid: int) -> None:
        self.coll.update_one({"_id": rid}, {"$inc": {"age": 1}})

    def change(self, rid: int) -> None:
        # A transaction needs a replica set. Without, a program looks whether the
        # record is still as it was.
        while True:
            record = self.coll.find_one({"_id": rid})
            changed = {**record, "age": record["age"] + 1}
            same = {"_id": rid, "age": record["age"]}
            if self.coll.replace_one(same, changed).matched_count:
                return

    def delete(self, rid: int) -> None:
        self.coll.delete_one({"_id": rid})

    def by_city(self, city: str) -> int:
        return len(self.coll.find({"city": city}).to_list())

    def age_range(self, low: int) -> int:
        # Senorita, SQLite and LMDB also order equal ages by the key, at no cost.
        # Here, that would take an index of its own.
        found = self.coll.find({"age": {"$gte": low}}).sort("age", 1).limit(50)
        return len(found.to_list())

    def scan_filter(self, threshold: float) -> int:
        return len(self.coll.find({"score": {"$gt": threshold}}).to_list())

    def top_scores(self) -> int:
        return len(self.coll.find().sort("score", -1).limit(20).to_list())

    def group_by_city(self) -> int:
        group = {"_id": "$city", "n": {"$sum": 1}, "avg": {"$avg": "$score"}}
        return len(self.coll.aggregate([{"$group": group}]).to_list())

    def close(self) -> None:
        self.client.drop_database("bench")


# --- LMDB ---------------------------------------------------------------------------------


class LmdbSystem:
    """Every commit is on the disk when it returns."""

    def __init__(self, path: Path) -> None:
        self.name = "lmdb"
        self.env = installed("lmdb").open(str(path), map_size=2**31, max_dbs=3)
        self.people = self.env.open_db(b"people")
        self.cities: Any = None
        self.ages: Any = None

    @staticmethod
    def _key(rid: int) -> bytes:
        return rid.to_bytes(8, "big")

    def _put(self, txn: Any, record: dict[str, Any], old: dict[str, Any] | None = None) -> None:
        key = self._key(record["_id"])
        txn.put(key, json.dumps(record).encode(), db=self.people)
        if self.cities is None:
            return
        for tree, name, encode in (
            (self.cities, "city", str.encode),
            (self.ages, "age", struct.Struct(">H").pack),
        ):
            if old is None or old[name] != record[name]:
                if old is not None:
                    txn.delete(encode(old[name]), key, db=tree)
                txn.put(encode(record[name]), key, db=tree)

    def bulk_insert(self, records: list[dict[str, Any]]) -> None:
        with self.env.begin(write=True) as txn:
            for record in records:
                self._put(txn, record)

    def insert_one(self, record: dict[str, Any]) -> None:
        with self.env.begin(write=True) as txn:
            self._put(txn, record)

    def worker(self) -> LmdbSystem:
        return self

    def create_indexes(self) -> None:
        self.cities = self.env.open_db(b"cities", dupsort=True)
        self.ages = self.env.open_db(b"ages", dupsort=True)
        with self.env.begin(write=True) as txn:
            for key, value in txn.cursor(db=self.people):
                record = json.loads(value)
                txn.put(record["city"].encode(), key, db=self.cities)
                txn.put(record["age"].to_bytes(2, "big"), key, db=self.ages)

    def get(self, rid: int) -> Any:
        with self.env.begin(db=self.people) as txn:
            value = txn.get(self._key(rid))
            return None if value is None else json.loads(value)

    def increment(self, rid: int) -> None:
        with self.env.begin(write=True) as txn:
            old = json.loads(txn.get(self._key(rid), db=self.people))
            self._put(txn, {**old, "age": old["age"] + 1}, old)

    change = increment

    def delete(self, rid: int) -> None:
        key = self._key(rid)
        with self.env.begin(write=True) as txn:
            old = json.loads(txn.pop(key, db=self.people))
            txn.delete(old["city"].encode(), key, db=self.cities)
            txn.delete(old["age"].to_bytes(2, "big"), key, db=self.ages)

    def by_city(self, city: str) -> int:
        with self.env.begin() as txn:
            found = txn.cursor(db=self.cities)
            if not found.set_key(city.encode()):
                return 0
            records = txn.cursor(db=self.people)
            return len([json.loads(value) for _, value in records.getmulti(found.iternext_dup())])

    def age_range(self, low: int) -> int:
        out: list[Any] = []
        with self.env.begin() as txn:
            found = txn.cursor(db=self.ages)
            if found.set_range(low.to_bytes(2, "big")):
                for key in found.iternext(keys=False):
                    out.append(json.loads(txn.get(key, db=self.people)))
                    if len(out) == 50:
                        break
        return len(out)

    def scan_filter(self, threshold: float) -> int:
        with self.env.begin() as txn:
            every = map(json.loads, txn.cursor(db=self.people).iternext(keys=False))
            return len([record for record in every if record["score"] > threshold])

    def top_scores(self) -> int:
        with self.env.begin() as txn:
            every = map(json.loads, txn.cursor(db=self.people).iternext(keys=False))
            return len(nlargest(20, every, key=itemgetter("score")))

    def group_by_city(self) -> int:
        groups: dict[str, list[float]] = defaultdict(list)
        with self.env.begin() as txn:
            for value in txn.cursor(db=self.people).iternext(keys=False):
                record = json.loads(value)
                groups[record["city"]].append(record["score"])
        return len({city: (len(s), sum(s) / len(s)) for city, s in groups.items()})

    def close(self) -> None:
        self.env.close()


# --- TinyDB -------------------------------------------------------------------------------


class TinySystem:
    """One JSON file, which every write writes anew, and every read reads."""

    def __init__(self, path: Path) -> None:
        tinydb = installed("tinydb")
        self.name = "tinydb"
        self.db = tinydb.TinyDB(path)
        self.where = tinydb.where
        self.document = tinydb.table.Document

    def _documents(self, records: Records) -> list[Any]:
        return [self.document(record, doc_id=record["_id"] + 1) for record in records]

    def bulk_insert(self, records: list[dict[str, Any]]) -> None:
        self.db.insert_multiple(self._documents(records))

    def insert_one(self, record: dict[str, Any]) -> None:
        self.db.insert(*self._documents([record]))

    def worker(self) -> None:
        return None

    def create_indexes(self) -> None:
        pass

    def get(self, rid: int) -> Any:
        return self.db.get(doc_id=rid + 1)

    def increment(self, rid: int) -> None:
        self.db.update(lambda record: record.update(age=record["age"] + 1), doc_ids=[rid + 1])

    change = increment

    def delete(self, rid: int) -> None:
        self.db.remove(doc_ids=[rid + 1])

    def by_city(self, city: str) -> int:
        return len(self.db.search(self.where("city") == city))

    def age_range(self, low: int) -> int:
        found = self.db.search(self.where("age") >= low)
        return len(sorted(found, key=lambda record: (record["age"], record["_id"]))[:50])

    def scan_filter(self, threshold: float) -> int:
        return len(self.db.search(self.where("score") > threshold))

    def top_scores(self) -> int:
        return len(nlargest(20, self.db.all(), key=itemgetter("score")))

    def group_by_city(self) -> int:
        groups: dict[str, list[float]] = defaultdict(list)
        for record in self.db.all():
            groups[record["city"]].append(record["score"])
        return len({city: (len(s), sum(s) / len(s)) for city, s in groups.items()})

    def close(self) -> None:
        self.db.close()
