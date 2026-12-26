"""Build a wheel of Senorita with profile-guided optimisation (PGO), to deploy.

Usage::

    python benchmarks/pgo.py            # writes dist/senorita-<version>-<tags>.whl
    python benchmarks/pgo.py --test     # then runs the test suite against that wheel

Run it in the development environment (``pip install -e ".[dev]"``) with the
Python that the server runs: the wheel is built for that Python. It needs the
LLVM tools of the Rust toolchain: ``rustup component add llvm-tools``.

1. Builds the extension with instrumentation (``-Cprofile-generate``).
2. Trains it: runs ``benchmarks/bench.py`` on it, which inserts, reads,
   updates, queries, scans and aggregates on every engine, encrypted or not,
   from threads and from asyncio.
3. Merges what the training counted (``llvm-profdata``).
4. Builds the wheel with ``-Cprofile-use``: the compiler arranges the code for
   the paths that the training took most.

On the benchmark machine the PGO build was 6-9% faster than the plain release
build on reads, inserts, scans and counts (M6 design, step 3). The editable
development build (``pip install -e .``) is not affected.

The flags go in ``CARGO_TARGET_<triple>_RUSTFLAGS``, which adds them to those
of a ``.cargo/config.toml``, if somebody has one. A ``RUSTFLAGS`` variable would
replace them all, so it is left out of these builds. Both builds name their target: a build without
one hashes the crates differently, the functions get other names, and the
profile would find little to apply to.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import sysconfig
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
#: Enough of every workload to count its paths, in about a minute, on Senorita alone.
TRAINING = ["--size", "5000", "--durable-ops", "200", "--queries", "1000", "--seconds", "0.5"]
TRAINING += ["--only", "senorita*"]


def run(cmd: list[str], *, cwd: Path = ROOT, env: dict[str, str] | None = None) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=cwd, env=env, check=True)


def rustc(*args: str) -> str:
    return subprocess.run(
        ["rustc", *args], capture_output=True, text=True, check=True
    ).stdout.strip()


def build_env(triple: str, flag: str, target_dir: Path) -> dict[str, str]:
    """The environment of a build with ``flag`` added to the compiler's flags."""
    env = {k: v for k, v in os.environ.items() if k not in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS")}
    name = f"CARGO_TARGET_{triple.upper().replace('-', '_')}_RUSTFLAGS"
    env[name] = f"{env.get(name, '')} {flag}".strip()
    # With a target named, the flags reach the extension and the crates it is
    # made of, but not build scripts and macros, which would otherwise write
    # profiles of their own while the build runs.
    env["CARGO_BUILD_TARGET"] = triple
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env["PYO3_PYTHON"] = sys.executable
    return env


def instrumented(work: Path, triple: str, profiles: Path) -> Path:
    """Build the extension with instrumentation; return its DLL."""
    target = work / "target-generate"
    flags = f"-Cprofile-generate={profiles.as_posix()}"
    if triple.startswith("aarch64-"):
        # Microsoft's linker puts zeros in front of the functions' names here, and
        # llvm-profdata cannot read such a profile (llvm/llvm-project#243922). The
        # one that comes with Rust does not. The wheel is linked as usual.
        flags += " -Clinker=rust-lld"
    env = build_env(triple, flags, target)
    run(
        [
            "cargo",
            "build",
            "--release",
            "-p",
            "senorita-python",
            "--features",
            "pyo3/extension-module",
        ],
        env=env,
    )
    return target / triple / "release" / "_core.dll"


def train(work: Path, dll: Path, profiles: Path) -> None:
    """Run the benchmarks on a copy of the package that holds ``dll``."""
    tree = work / "python"
    shutil.copytree(
        ROOT / "python" / "senorita",
        tree / "senorita",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyd"),
    )
    suffix = sysconfig.get_config_var("EXT_SUFFIX")
    shutil.copy2(dll, tree / "senorita" / f"_core{suffix}")
    # PYTHONPATH comes before the editable install's path, so this copy loads.
    env = dict(os.environ, PYTHONPATH=str(tree))
    bench = ROOT / "benchmarks" / "bench.py"
    print("+ training:", bench.name, *TRAINING, flush=True)
    subprocess.run(
        [sys.executable, str(bench), *TRAINING],
        cwd=work,
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if not any(profiles.glob("*.profraw")):
        raise SystemExit("the training wrote no profile")


def wheel(work: Path, triple: str, merged: Path, out: Path) -> Path:
    """Build the wheel with the profile; return its path."""
    env = build_env(triple, f"-Cprofile-use={merged.as_posix()}", work / "target-use")
    wheels = work / "wheel"
    run(
        [sys.executable, "-m", "pip", "wheel", str(ROOT), "--no-deps", "--wheel-dir", str(wheels)],
        env=env,
    )
    (made,) = wheels.glob("senorita-*.whl")
    return Path(shutil.copy2(made, out / made.name))


def main(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, default=ROOT / "dist", help="where the wheel goes")
    parser.add_argument("--test", action="store_true", help="run the tests against the wheel")
    args = parser.parse_args(argv)
    triple = next(
        line.split(": ", 1)[1] for line in rustc("-vV").splitlines() if line.startswith("host: ")
    )
    profdata = Path(
        rustc("--print", "sysroot"), "lib", "rustlib", triple, "bin", "llvm-profdata.exe"
    )
    if not profdata.is_file():
        raise SystemExit(f"{profdata} is missing: run `rustup component add llvm-tools`")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="senorita-pgo-") as tmp:
        work = Path(tmp)
        profiles = work / "profiles"
        dll = instrumented(work, triple, profiles)
        train(work, dll, profiles)
        merged = work / "senorita.profdata"
        run([str(profdata), "merge", "-o", str(merged), str(profiles)])
        built = wheel(work, triple, merged, out)
        print(f"built {built}", flush=True)
        if args.test:
            # In a new environment, as the release workflow does it.
            run([sys.executable, str(ROOT / ".github" / "scripts" / "test_wheel.py"), str(built)])
            print(f"the tests passed against {built.name}", flush=True)
    return built


if __name__ == "__main__":
    main()
