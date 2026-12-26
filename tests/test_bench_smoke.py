"""The benchmark harness must keep working (it is not a test of speed)."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent / "benchmarks" / "bench.py"


def test_harness_runs_every_workload_on_every_system(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(BENCH.parent)  # as for a program: it imports others.py
    spec = importlib.util.spec_from_file_location("senorita_bench", BENCH)
    assert spec is not None and spec.loader is not None
    bench = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bench)
    out = tmp_path / "results.json"
    report = bench.main(
        [
            "--size",
            "300",
            "--durable-ops",
            "5",
            "--queries",
            "40",
            "--seconds",
            "0.1",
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
    features = {w for w in runs if w.startswith("features: ")}
    rotation = {"change the data key (pages)"}
    everywhere = runs.keys() - uncached - asyncs - features - rotation
    # On every system: eleven single-threaded workloads, one per concurrent thread
    # count, and the mixed ones. Through the async API: three, and one per
    # concurrent task count.
    assert len(everywhere) == 11 + len(bench.CONCURRENT_THREADS) + len(bench.MIXES)
    assert len(features) == 14
    assert len(asyncs) == 3 + len(bench.CONCURRENT_TASKS)
    assert len(uncached) == 2
    encrypted = {"senorita-btree-encrypted"}
    for names, where in (
        (everywhere, systems),
        (asyncs, {"senorita-btree", "senorita-btree-relaxed", "senorita-memory"}),
        (features, {"senorita-btree", "senorita-memory"}),
        (uncached, {"senorita-btree", *encrypted}),
        (rotation, encrypted),
    ):
        for name in names:
            assert runs[name] == dict.fromkeys(where, 2), name
    assert all(r.ops > 0 and r.ops_per_sec > 0 for r in report.results)
    written = json.loads(out.read_text(encoding="utf-8"))
    assert len(written["results"]) == len(report.results)
    # Results get published: the home folder has the name of whoever ran this in it.
    assert bench.without_home(Path.home() / "x" / "y") == str(Path("~", "x", "y"))
    assert written["environment"]["data_directory"] == bench.without_home(tmp_path)
    assert "| Workload |" in capsys.readouterr().out


@pytest.mark.parametrize("vacuum", ["on", "off"])
def test_the_latency_program(tmp_path: Path, vacuum: str) -> None:
    """It replaces a job of the maintenance thread, which may change."""
    spec = importlib.util.spec_from_file_location("senorita_latency", BENCH.parent / "latency.py")
    assert spec is not None and spec.loader is not None
    latency = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(latency)
    small = ["--records", "500", "--seconds", "1.5", "--readers", "1", "--writers", "1"]
    [result] = latency.main([*small, "--vacuum", vacuum, "--dir", str(tmp_path)])
    assert set(result["operations"]) == {"read_id", "query", "update"}
    assert all(kind["count"] > 0 for kind in result["operations"].values())
    assert (result["vacuum_steps"] > 0) is (vacuum == "on")


def test_pgo_builds_add_their_flags_to_the_configured_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A whole PGO build takes minutes: `python benchmarks/pgo.py --test` runs
    # it. This checks the part that could go wrong without failing: the flags.
    spec = importlib.util.spec_from_file_location("senorita_pgo", BENCH.parent / "pgo.py")
    assert spec is not None and spec.loader is not None
    pgo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pgo)
    triple = "x86_64-pc-windows-msvc"
    name = "CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS"
    monkeypatch.setenv("RUSTFLAGS", "-C opt-level=0")  # would replace all others
    monkeypatch.setenv(name, "-C debuginfo=1")
    env = pgo.build_env(triple, "-Cprofile-use=C:/p/senorita.profdata", tmp_path)
    assert "RUSTFLAGS" not in env
    assert env[name] == "-C debuginfo=1 -Cprofile-use=C:/p/senorita.profdata"
    assert env["CARGO_BUILD_TARGET"] == triple  # build scripts get no profile flags
    assert env["CARGO_TARGET_DIR"] == str(tmp_path)
    assert env["PYO3_PYTHON"] == sys.executable
