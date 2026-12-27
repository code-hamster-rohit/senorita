"""The guide for beginners, docs/first-steps.md, is played through as its reader does it.

Every piece of code is typed at Python's prompt, or run as a program, and has to
print what the guide shows below it. After changing the guide:

    python tests/test_first_steps.py --write

runs it, and writes down what is printed now. What the blocks mean:

- ``toml``: this is the whole ``senorita.toml`` from now on.
- ``python``: typed at the prompt. If it begins with ``# name.py``, it is a program:
  the prompt is closed, and the file is written and run.
- ``console``: commands after a ``>``, and what they print. ``console second``: in a
  second window, while the prompt stays open.
- ``text``: what was printed. A second one in a row, or one after a setup file: the
  last program is run once more.
- Blocks without a language are only there to be read.
"""

import ast
import contextlib
import io
import os
import platform
import re
import shlex
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

import pytest

import senorita
from senorita._client.main import MainDatabase

GUIDE = Path(__file__).parent.parent / "docs" / "first-steps.md"

#: Where the reader works, for the guide.
FOLDER = r"C:\Users\you\shop"

BLOCK = re.compile(r"^```(\w+(?: second)?)\n(.*?)^```$", re.M | re.S)

#: What differs from run to run, and what it counts as.
VARIES = [
    (re.compile(r"\b[A-HJ-NP-Za-km-z][1-9A-HJ-NP-Za-km-z]{15}\b"), "<id>"),
    (re.compile(r"\b\d{4}-\d\d-\d\d-\d{6}\b"), "<time>"),
    (re.compile(r"\b\d[\d,.]*(?= (?:ms|µs|seconds|times)\b)"), "<number>"),
    (re.compile(r"\bpid \d+ on [\w-]+"), "<program>"),
    # On a busy computer, not all customers come before the first sale. With 2 left, no
    # sale would be lost, and the careless function would have nothing to show.
    (re.compile(r"(?<=Careless: 10 of 12 lamps sold, left: )(?:[3-9]|1[01])$", re.M), "<too many>"),
]

#: What the log says on a slow computer, and not on others.
LOG = re.compile(r"^(?:slow \w+|\d+ queries of) .*\n", re.M)


class Reader:
    """Somebody who does what the guide says, in a folder of their own."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.names: dict[str, object] = {}
        self.last: list[str] = []

    def starts_again(self) -> None:
        """Leaves the prompt, and forgets all variables."""
        senorita.db.close()
        senorita.db = MainDatabase()
        self.names = {"__name__": "__main__", "exit": self.starts_again}
        for file in self.folder.glob("*.py"):
            sys.modules.pop(file.stem, None)

    def types(self, code: str) -> str:
        """What the prompt shows after this code."""
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            try:
                for statement in ast.parse(code).body:
                    typed = compile(ast.Interactive([statement]), "<prompt>", "single")
                    exec(typed, self.names)
            except Exception as error:
                print("".join(traceback.format_exception_only(error)), end="")
        return self.as_shown(printed.getvalue())

    def runs(self, arguments: list[str]) -> str:
        """What ``python ...`` prints in the terminal, of an error only the end."""
        self.last = arguments
        done = subprocess.run(
            [sys.executable, *arguments],
            cwd=self.folder,
            capture_output=True,
            encoding="utf-8",
            timeout=120,
        )
        done.stderr = LOG.sub("", done.stderr)
        _, _, error = done.stderr.rpartition("\n  ")
        if error and "Traceback" in done.stderr:
            error = error.partition("\n")[2]
        return self.as_shown(done.stdout + (error if "Traceback" in done.stderr else done.stderr))

    def as_shown(self, text: str) -> str:
        text = text.replace(str(self.folder), FOLDER).replace(platform.node(), "MY-PC")
        text = re.sub(r"\b[A-Z0-9]{4}(-[A-Z0-9]{4}){6}\b", "-".join(["XXXX"] * 7), text)
        return "".join(f"{line.rstrip()}\n" for line in text.splitlines())

    def does(self, language: str, text: str) -> str:
        """What the reader sees after doing what this block says."""
        if language == "toml":
            self.starts_again()
            (self.folder / "senorita.toml").write_text(text, encoding="utf-8")
            return ""
        if language == "python":
            if program := re.match(r"# (\w+\.py)\n", text):
                self.starts_again()
                (self.folder / program[1]).write_text(text, encoding="utf-8")
                return self.runs([program[1]])
            return self.types(text)
        assert language.startswith("console")
        if language == "console":
            self.starts_again()
        seen = ""
        for line in text.splitlines():
            if line.startswith("> "):
                python, *arguments = shlex.split(line[2:])
                assert python == "python"
                seen += f"{line}\n{self.runs(arguments)}"
        return seen


def same(text: str) -> str:
    for pattern, name in VARIES:
        text = pattern.sub(name, text)
    return text


def played(guide: str, reader: Reader) -> tuple[str, list[str]]:
    """The guide with what is printed today, and where that differs."""
    wrong: list[str] = []
    seen: str | None = None

    def line(at: int) -> int:
        return guide.count("\n", 0, at) + 1

    def look(match: re.Match[str]) -> str:
        nonlocal seen
        language, text = match.groups()
        if language == "text":
            now = seen if seen is not None else reader.runs(reader.last)
            seen = None
        else:
            if seen:
                wrong.append(f"line {line(match.start())}: not shown before it:\n{seen}")
            now = reader.does(language, text)
            seen = now if language == "python" else None
            if not language.startswith("console"):
                return match[0]
        if same(now) == same(text):
            return match[0]
        wrong.append(f"line {line(match.start())}:\n{text}--- but it prints\n{now}")
        return f"```{language}\n{now}```"

    return BLOCK.sub(look, guide), wrong


@contextlib.contextmanager
def reader_in(folder: Path):
    before, old = Path.cwd(), senorita.db
    folder.mkdir()
    os.chdir(folder)
    sys.path.insert(0, str(folder))
    reader = Reader(folder)
    senorita.db = MainDatabase()
    try:
        reader.starts_again()
        yield reader
        reader.starts_again()
    finally:
        os.chdir(before)
        sys.path.remove(str(folder))
        senorita.db = old


def test_the_guide_for_beginners(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("SENORITA_"):
            monkeypatch.delenv(name)
    with reader_in(tmp_path / "shop") as reader:
        _, wrong = played(GUIDE.read_text(encoding="utf-8"), reader)
    assert not wrong, "\n".join(wrong)


if __name__ == "__main__" and sys.argv[1:] == ["--write"]:
    with (
        tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as made,
        reader_in(Path(made).resolve() / "shop") as reader,
    ):
        now, wrong = played(GUIDE.read_text(encoding="utf-8"), reader)
    GUIDE.write_text(now, encoding="utf-8", newline="\n")
    print(*wrong, f"wrote {GUIDE}", sep="\n")
