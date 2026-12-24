"""Latency of reads and writes while the maintenance thread runs (M7 design, step 1).

A durable cluster holds ``--records`` records (``bench.make_record``) with
indexes on ``city`` and ``age``. Writer threads update random records by
``_id`` (``$inc`` on the indexed ``age``, so both the record and an index
entry get a new version each time); reader threads read random records by
``_id`` and run a small indexed query, in turn. Every operation's latency is
recorded. Each thread pauses ``--pause-ms`` between two operations, as the
requests of a web application come, so the numbers show what the engine does
to a request rather than how busy threads queue for the GIL.

The maintenance thread runs as usual, every half second. ``--vacuum off``
leaves vacuum out of it, for a comparison; ``on`` also records what each
vacuum step did. Both replace a private method of the maintenance thread:
this is a tool for working on Senorita, not an example.

The report gives, for reads by ``_id``, queries and updates: how many, p50,
p99, p99.9 and the maximum; how long the engine latch was held and waited for,
by holder (``Cluster.metrics()["latch"]``); and the vacuum steps.

Usage::

    python benchmarks/latency.py                          # 100,000 records, 60 s
    python benchmarks/latency.py --vacuum off
    python benchmarks/latency.py --encrypted --cache 16MiB --runs 3 --json out.json
    python benchmarks/latency.py --checkpoint-interval 15 # checkpoints during the run

Run it on an idle machine, on a local disk that is not synced to a cloud.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import sys
import tempfile
import threading
import time
from array import array
from collections.abc import Callable
from pathlib import Path
from typing import Any

import senorita
from senorita._client import _maintenance
from senorita._client.compaction import VACUUM_BUDGET

sys.path.insert(0, str(Path(__file__).resolve().parent))
from bench import CITIES, make_record

#: Operations slower than this are kept with their time, to see what they met.
SLOW_NS = 2_000_000


class Recorder:
    """One thread's latencies of one kind of operation."""

    def __init__(self) -> None:
        self.times = array("q")
        #: (start, latency) of the slow ones, in perf_counter_ns time.
        self.slow: list[tuple[int, int]] = []

    def run(self, operation: Callable[[], object]) -> None:
        start = time.perf_counter_ns()
        operation()
        took = time.perf_counter_ns() - start
        self.times.append(took)
        if took >= SLOW_NS:
            self.slow.append((start, took))


class VacuumLog:
    """Replaces the maintenance thread's vacuum job, keeping what each step did."""

    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled
        #: (start, end, report) per step, in perf_counter_ns time.
        self.steps: list[tuple[int, int, dict[str, Any]]] = []

    def job(self, maintenance: Any, cluster: Any) -> None:
        if not self.enabled or cluster._commits == maintenance.vacuumed_at:
            return
        commits = cluster._commits
        start = time.perf_counter_ns()
        report = cluster._engine._core.vacuum(VACUUM_BUDGET)
        self.steps.append((start, time.perf_counter_ns(), dict(report)))
        if report["finished"]:
            maintenance.vacuumed_at = commits


def quantiles(times: array[int] | list[int]) -> dict[str, float]:
    """Milliseconds."""
    if not times:
        return {"count": 0}
    ordered = sorted(times)

    def at(q: float) -> float:
        return ordered[min(len(ordered) - 1, int(q * len(ordered)))] / 1e6

    return {
        "count": len(ordered),
        "p50": at(0.5),
        "p99": at(0.99),
        "p999": at(0.999),
        "max": ordered[-1] / 1e6,
    }


def load(path: Path, records: int, encryption: Any, seed: int) -> None:
    rng = random.Random(seed)
    with senorita.open_cluster(path, create=True, encryption=encryption) as cluster:
        coll = cluster["bench"]["people"]
        batch = 1_000
        for first in range(0, records, batch):
            coll.insert_many(make_record(i, rng) for i in range(first, min(first + batch, records)))
        coll.create_index("city")
        coll.create_index("age")


def measure(args: argparse.Namespace, path: Path, encryption: Any, seed: int) -> dict[str, Any]:
    vacuum = VacuumLog(args.vacuum == "on")
    original = _maintenance.Maintenance._vacuum
    _maintenance.Maintenance._vacuum = lambda self, cluster: vacuum.job(self, cluster)  # type: ignore[method-assign]
    settings: dict[str, Any] = {"cache_size": args.cache, "encryption": encryption}
    if args.checkpoint_interval is not None:
        settings["checkpoint_interval"] = args.checkpoint_interval
    try:
        with senorita.open_cluster(path, **settings) as cluster:
            coll = cluster["bench"]["people"]
            coll.count()  # brings the records' pages into the cache, as far as they fit
            logged = cluster.metrics()["log"]["written_bytes"]
            stop = threading.Event()
            pause = args.pause_ms / 1000
            kinds = ("read_id", "query", "update")
            recorders: dict[str, list[Recorder]] = {kind: [] for kind in kinds}

            def reader(n: int) -> None:
                rng = random.Random(seed * 1000 + n)
                by_id, query = Recorder(), Recorder()
                recorders["read_id"].append(by_id)
                recorders["query"].append(query)
                while not stop.is_set():
                    rid = rng.randrange(args.records)
                    by_id.run(lambda rid=rid: coll.find_one({"_id": rid}))
                    time.sleep(pause)
                    city = rng.choice(CITIES)
                    query.run(lambda city=city: coll.find({"city": city}, limit=10).to_list())
                    time.sleep(pause)

            def writer(n: int) -> None:
                rng = random.Random(seed * 1000 + 500 + n)
                update = Recorder()
                recorders["update"].append(update)
                while not stop.is_set():
                    rid = rng.randrange(args.records)
                    update.run(lambda rid=rid: coll.update_one({"_id": rid}, {"$inc": {"age": 1}}))
                    time.sleep(pause)

            threads = [threading.Thread(target=reader, args=(n,)) for n in range(args.readers)] + [
                threading.Thread(target=writer, args=(n,)) for n in range(args.writers)
            ]
            began = time.perf_counter_ns()
            for thread in threads:
                thread.start()
            time.sleep(args.seconds)
            stop.set()
            for thread in threads:
                thread.join()
            ended = time.perf_counter_ns()
            metrics = cluster.metrics()
            latch = metrics["latch"]
            logged = metrics["log"]["written_bytes"] - logged
            checkpoints = metrics["checkpoints"]
    finally:
        _maintenance.Maintenance._vacuum = original  # type: ignore[method-assign]

    seconds = (ended - began) / 1e9
    out: dict[str, Any] = {
        "seconds": seconds,
        "operations": {},
        "log_bytes_per_second": logged / seconds,
        "checkpoints": {"done": checkpoints["done"], "took": checkpoints["took"]},
    }
    slow: list[tuple[int, int, str]] = []
    for kind, parts in recorders.items():
        times = [t for part in parts for t in part.times]
        out["operations"][kind] = quantiles(times) | {"per_second": len(times) / seconds}
        slow += [(start, took, kind) for part in parts for start, took in part.slow]

    def ms(summary: dict[str, float]) -> dict[str, float]:
        keys = ("p50", "p99", "max")
        return {"count": summary["count"]} | {k: round(summary[k] * 1e3, 3) for k in keys}

    out["latch_held"] = {k: ms(v) for k, v in latch["held"].items() if v["count"]}
    out["latch_waited"] = {k: ms(v) for k, v in latch["waited"].items() if v["count"]}
    steps = vacuum.steps
    out["vacuum_steps"] = len(steps)
    if steps:
        walls = [end - start for start, end, _ in steps]
        out["vacuum_step_ms"] = quantiles(walls)
        out["vacuum_examined"] = statistics.mean(r["examined"] for _, _, r in steps)
        out["vacuum_removed"] = statistics.mean(r["removed"] for _, _, r in steps)
        if "profile" in steps[0][2]:
            # Times summed over a step's slices, but the longest hold of one.
            phases = ("walk", "deletes", "directory", "append", "checkpoint", "longest_hold")
            out["vacuum_phases_ms"] = {
                phase: quantiles([r["profile"][i] for _, _, r in steps])
                for i, phase in enumerate(phases)
            }
            counts = ("pages", "log_bytes", "cache_misses", "slices")
            out["vacuum_counts"] = {
                name: statistics.mean(r["profile_counts"][i] for _, _, r in steps)
                for i, name in enumerate(counts[: len(steps[0][2]["profile_counts"])])
            }
        # Which slow operations overlapped a vacuum step.
        during = sum(
            1 for start, took, _ in slow if any(s < start + took and start < e for s, e, _ in steps)
        )
        out["slow_during_vacuum"] = {"slow": len(slow), "during_a_step": during}
    else:
        out["slow_during_vacuum"] = {"slow": len(slow), "during_a_step": 0}
    return out


def main(argv: list[str] | None = None) -> list[dict[str, Any]]:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--readers", type=int, default=4)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--pause-ms", type=float, default=1.0, help="between two operations")
    parser.add_argument("--cache", default="64MiB", help="cache_size of the measured cluster")
    parser.add_argument(
        "--checkpoint-interval", type=float, help="seconds; so that checkpoints come during a run"
    )
    parser.add_argument("--encrypted", action="store_true")
    parser.add_argument("--vacuum", choices=("on", "off"), default="on")
    parser.add_argument("--runs", type=int, default=1, help="each on freshly loaded data")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json", type=Path, help="write the results here")
    parser.add_argument("--dir", type=Path, help="where to put the data (default: a temp dir)")
    args = parser.parse_args(argv)

    encryption: Any = "none"
    if args.encrypted:
        os.environ.setdefault("SENORITA_MASTER_KEY", senorita.generate_key())
        encryption = senorita.Encryption("env")
    results = []
    for run in range(args.runs):
        with tempfile.TemporaryDirectory(dir=args.dir, prefix="senorita-latency-") as tmp:
            path = Path(tmp) / "cluster"
            load(path, args.records, encryption, args.seed + run)
            result = measure(args, path, encryption, args.seed + run)
        result["run"] = run
        results.append(result)
        print(json.dumps(result, indent=1), flush=True)
    if args.json:
        settings = {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()}
        args.json.write_text(json.dumps({"settings": settings, "runs": results}, indent=1))
    return results


if __name__ == "__main__":
    main()
