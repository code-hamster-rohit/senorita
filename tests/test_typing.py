"""What type checkers, and so editors, know about a program that uses Senorita."""

from __future__ import annotations

import sys
from pathlib import Path

from mypy import api as mypy


def test_a_program_with_strict_type_checking(tmp_path: Path) -> None:
    program = Path(__file__).with_name("typed_application.py")
    options = ["--strict", "--config-file=", f"--python-executable={sys.executable}"]
    said, errors, code = mypy.run([*options, f"--cache-dir={tmp_path}", str(program)])
    assert code == 0, said + errors
