"""Workload for test_btree.py's kill test (not a test module itself).

Usage: python crash_worker.py <cluster dir> <first id>

Inserts records with consecutive ids and prints each id only after the write
has returned, i.e. after it was acknowledged as durable. The test kills this
process at random moments and checks that every printed id survived.
"""

import sys

import senorita

path, first = sys.argv[1], int(sys.argv[2])
cluster = senorita.open(
    path,
    create=True,
    page_size=4096,
    cache_size="8MiB",
    wal_segment_size="1MiB",
    checkpoint_wal_size="2MiB",
)
records = cluster["crash"]["records"]
i = first
while True:
    records.insert_one({"_id": i, "payload": "x" * (i % 700)})
    if i % 5 == 0:
        records.update_one({"_id": i - 1}, {"$inc": {"touched": 1}})
    print(i, flush=True)
    i += 1
