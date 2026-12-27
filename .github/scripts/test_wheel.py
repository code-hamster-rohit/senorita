"""Install a wheel in a new environment and run the test suite against it.

Usage::

    python .github/scripts/test_wheel.py dist/senorita-<version>-<tags>.whl

The release workflow runs it for every wheel, on the wheel's own processor and
Python, before anything is published (M7 design, step 5). The environment gets
the wheel with its ``dev`` extra, the tools the suite needs. Before the tests,
it checks that ``senorita`` and its extension are imported from the wheel: the
checkout's ``python/`` folder holds the same package without its extension,
and must not be what the suite tests.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

#: Run in the new environment, from the root of the checkout as pytest is:
#: the modules must come from that environment, not from the checkout.
CHECK = """
import pathlib, sys
import senorita, senorita._core as core
prefix = pathlib.Path(sys.prefix).resolve()
for module in (senorita, core):
    where = pathlib.Path(module.__file__).resolve()
    if not where.is_relative_to(prefix):
        sys.exit(f"{module.__name__} was imported from {where}, not from the wheel")
print(f"senorita {senorita.__version__}, {pathlib.Path(core.__file__).name}, Python {sys.version}")
"""


def run(cmd: list[str], *, cwd: Path) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=cwd, check=True)


def main(argv: list[str] | None = None) -> None:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        raise SystemExit(__doc__)
    wheel = Path(args[0]).resolve()
    if not wheel.is_file():
        raise SystemExit(f"{wheel} is not a file")
    with tempfile.TemporaryDirectory(prefix="senorita-wheel-") as tmp:
        venv = Path(tmp) / "venv"
        run([sys.executable, "-m", "venv", str(venv)], cwd=ROOT)
        python = str(venv / "Scripts" / "python.exe")
        run([python, "-m", "pip", "install", f"{wheel}[dev]"], cwd=ROOT)
        run([python, "-c", CHECK], cwd=ROOT)
        run([python, "-m", "pytest", "-p", "no:cacheprovider"], cwd=ROOT)


if __name__ == "__main__":
    main()
