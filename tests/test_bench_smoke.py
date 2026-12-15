"""The benchmark harness must keep working (it is not a test of speed)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent / "benchmarks" / "bench.py"


def test_harness_runs_every_workload_on_every_system(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = importlib.util.spec_from_file_location("senorita_bench", BENCH)
    assert spec is not None and spec.loader is not None
    bench = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = bench  # @dataclass needs the module registered (3.11-3.14)
    try:
        spec.loader.exec_module(bench)
    except BaseException:
        del sys.modules[spec.name]
        raise
    out = tmp_path / "results.json"
    report = bench.main(
        [
            "--size",
            "300",
            "--durable-ops",
            "5",
            "--queries",
            "40",
            "--repeat",
            "2",
            "--dir",
            str(tmp_path),
            "--json",
            str(out),
        ]
    )
    systems = {r.system for r in report.results}
    assert systems == {
        "senorita-btree",
        "senorita-btree-encrypted",
        "senorita-btree-relaxed",
        "senorita-memory",
        "sqlite",
        "sqlite-normal",
    }
    runs: dict[str, dict[str, int]] = {}  # workload -> system -> how often it ran
    for r in report.results:
        of = runs.setdefault(r.workload, {})
        of[r.system] = of.get(r.system, 0) + 1
    uncached = {w for w in runs if w.startswith("uncached: ")}
    asyncs = {w for w in runs if w.startswith("async: ")}
    rotation = {"change the data key (pages)"}
    everywhere = runs.keys() - uncached - asyncs - rotation
    # On every system: eight single-threaded workloads, and one per concurrent
    # thread count. Through the async API: three, and one per concurrent task
    # count.
    assert len(everywhere) == 8 + len(bench.CONCURRENT_THREADS)
    assert len(asyncs) == 3 + len(bench.CONCURRENT_TASKS)
    assert len(uncached) == 2
    encrypted = {"senorita-btree-encrypted"}
    for names, where in (
        (everywhere, systems),
        (asyncs, {"senorita-btree", "senorita-btree-relaxed", "senorita-memory"}),
        (uncached, {"senorita-btree", *encrypted}),
        (rotation, encrypted),
    ):
        for name in names:
            assert runs[name] == dict.fromkeys(where, 2), name
    assert all(r.ops > 0 and r.ops_per_sec > 0 for r in report.results)
    assert out.exists() and '"environment"' in out.read_text(encoding="utf-8")
    assert "| Workload |" in capsys.readouterr().out
