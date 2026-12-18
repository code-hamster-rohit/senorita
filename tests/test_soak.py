"""The soak program for a moment, so that it keeps working. ``tests/soak.py``
explains it; run it by itself for longer."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def test_a_short_soak(tmp_path: Path) -> None:
    minutes = float(os.environ.get("SENORITA_SOAK_MINUTES", "0.5"))
    program = Path(__file__).with_name("soak.py")
    done = subprocess.run(
        [
            sys.executable,
            str(program),
            "--minutes",
            str(minutes),
            "--seconds",
            "6",
            "--dir",
            str(tmp_path / "soak"),
        ],
        capture_output=True,
        text=True,
        timeout=minutes * 60 + 180,
    )
    assert done.returncode == 0, f"{done.stdout[-3000:]}\n{done.stderr[-6000:]}"
    assert "all is well" in done.stdout
