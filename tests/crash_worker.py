"""Workload for test_btree.py's kill tests (not a test module itself).

Usage: python crash_worker.py <cluster dir> <first id> [threads] [durability]

Inserts records with consecutive ids and prints each id only after the write
has returned, i.e. after it was acknowledged as durable. The test kills this
process at random moments and checks that every printed id survived.

With several threads, thread ``t`` inserts ids ``first + t``, ``first + t +
threads``, ... at the same time as the others, so their commits share log
syncs (group commit). ``durability`` is the cluster's mode (default
"group"). Any error ends the process, so the test never waits on a worker that
stopped writing.
"""

import os
import sys
import threading
import traceback

import senorita

path, first = sys.argv[1], int(sys.argv[2])
threads = int(sys.argv[3]) if len(sys.argv) > 3 else 1
durability = sys.argv[4] if len(sys.argv) > 4 else "group"
cluster = senorita.open(
    path,
    create=True,
    durability=durability,
    page_size=4096,
    cache_size="8MiB",
    wal_segment_size="1MiB",
    checkpoint_wal_size="2MiB",
)
records = cluster["crash"]["records"]

if threads == 1:
    i = first
    while True:
        records.insert_one({"_id": i, "payload": "x" * (i % 700)})
        if i % 5 == 0:
            records.update_one({"_id": i - 1}, {"$inc": {"touched": 1}})
        print(i, flush=True)
        i += 1
else:
    printing = threading.Lock()

    def write(t: int) -> None:
        try:
            i = first + t
            while True:
                records.insert_one({"_id": i, "payload": "x" * (i % 700)})
                with printing:
                    sys.stdout.write(f"{i}\n")
                    sys.stdout.flush()
                i += threads
        except BaseException:
            traceback.print_exc()
            os._exit(1)

    for t in range(threads):
        threading.Thread(target=write, args=(t,), daemon=True).start()
    threading.Event().wait()  # until killed
