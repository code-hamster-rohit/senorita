"""docs/fastapi.md builds an application, step by step. This follows it: the
``python`` blocks are put together to one ``main.py``, and the requests in the
``http`` blocks are sent to it, each to the application as it is at that point.
At the end, it has to be the example, examples/fastapi/main.py.

After changing the guide, this writes down the answers and the example:

    python tests/test_fastapi_guide.py --write
"""

import ast
import json
import os
import re
import subprocess
import sys
import tempfile
import textwrap
import tomllib
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).parent.parent
GUIDE = ROOT / "docs" / "fastapi.md"
EXAMPLE = ROOT / "examples" / "fastapi"

BLOCK = re.compile(r"^( *)```(python|http|toml)\n(.*?)^\1```$", re.M | re.S)

#: What differs from run to run: ids and times.
VARIES = re.compile(r'"(?:[A-HJ-NP-Za-km-z][1-9A-HJ-NP-Za-km-z]{15}|\d{4}-\d\d-\d\dT[\d:.]+Z)"')

HEAD = '''"""A small shop with FastAPI and Senorita. docs/fastapi.md builds it, step by step."""

'''


class Program:
    """``main.py``, as far as the guide has come."""

    def __init__(self) -> None:
        self.imports: list[str] = []
        self.parts: dict[str, str] = {}

    def add(self, code: str) -> None:
        """What has the name of something that is there takes its place. An
        endpoint goes to the end, because it may use what came in between."""
        lines = code.splitlines()
        for node in ast.parse(code).body:
            if isinstance(node, ast.Import | ast.ImportFrom):
                self.imports.append(ast.unparse(node))
                continue
            above = [line.lineno for line in getattr(node, "decorator_list", [])]
            source = "\n".join(lines[min([node.lineno, *above]) - 1 : node.end_lineno])
            match node:
                case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.ClassDef():
                    name = node.name
                case ast.Assign(targets=[ast.Name(id=name)]):
                    pass
                case _:
                    name = source
            if source.startswith("@app."):
                self.parts.pop(name, None)
            self.parts[name] = source

    def __str__(self) -> str:
        return "\n\n\n".join(["\n".join(dict.fromkeys(self.imports)), *self.parts.values()]) + "\n"


class Visitor:
    """Sends the requests, and starts the server again after each change."""

    def __init__(self) -> None:
        self.client: TestClient | None = None

    def leaves(self) -> None:
        if self.client is not None:
            self.client.__exit__(None, None, None)
            self.client = None

    def asks(self, program: Program, request: str) -> str:
        if self.client is None:
            names: dict[str, object] = {"__name__": "main"}
            exec(compile(str(program), "main.py", "exec"), names)
            app = names["app"]
            assert isinstance(app, FastAPI)
            self.client = TestClient(app, raise_server_exceptions=False)
            self.client.__enter__()
        (method, _, path), *rest = (line.partition(" ") for line in request.splitlines())
        lines = ["".join(line) for line in rest]
        headers = {"Content-Type": "application/json"}
        headers |= dict(line.split(": ", 1) for line in lines if re.match(r"[\w-]+: ", line))
        body = "\n".join(line for line in lines if not re.match(r"[\w-]+: ", line))
        answer = self.client.request(method, path, content=body or None, headers=headers)
        return f"{answer.status_code} {shown(answer.json()) if answer.content else ''}".strip()


def shown(value: object) -> str:
    """JSON on one line if it is short, or else a line for each field."""
    text = json.dumps(value, ensure_ascii=False)
    if len(text) <= 90 or not isinstance(value, dict):
        return text
    fields = (f"  {json.dumps(k)}: {json.dumps(v, ensure_ascii=False)}" for k, v in value.items())
    return "{\n" + ",\n".join(fields) + "\n}"


def followed(guide: str) -> tuple[str, Program, list[str]]:
    """The guide with the answers of today, the application, and what is wrong."""
    program, visitor, wrong = Program(), Visitor(), []

    def look(match: re.Match[str]) -> str:
        indent, language, code = match.groups()
        code = textwrap.dedent(code)
        if language == "toml":
            Path("senorita.toml").write_text(code, encoding="utf-8")
        elif language == "python" and not code.startswith("# test_main.py"):
            visitor.leaves()
            program.add(code)
        elif language == "http":
            request, _, before = code.strip().partition("\n\n")
            now = visitor.asks(program, request)
            if VARIES.sub("<varies>", before) != VARIES.sub("<varies>", now):
                line = guide.count("\n", 0, match.start()) + 1
                wrong.append(f"line {line}: {request}\n{before}\n--- but the answer is\n{now}")
                block = f"```http\n{request}\n\n{now}\n```"
                return textwrap.indent(block, indent, lambda line: bool(line.strip()))
        return match[0]

    try:
        return BLOCK.sub(look, guide), program, wrong
    finally:
        visitor.leaves()


@contextmanager
def working_in(folder: Path) -> Iterator[None]:
    before = Path.cwd()
    os.chdir(folder)
    try:
        yield
    finally:
        os.chdir(before)


def statements(code: str) -> tuple[set[str], list[str]]:
    """The names that it imports, and all the rest in its order."""
    imports, others = set(), []
    for node in ast.parse(code).body:
        if isinstance(node, ast.Import | ast.ImportFrom):
            origin = getattr(node, "module", None)
            imports |= {f"{origin}: {ast.unparse(name)}" for name in node.names}
        elif not isinstance(node, ast.Expr):  # the text at the top
            others.append(ast.unparse(node))
    return imports, others


def test_the_guide_builds_the_example(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("SENORITA_"):
            monkeypatch.delenv(name)
    guide = GUIDE.read_text(encoding="utf-8")
    with working_in(tmp_path):
        _, program, wrong = followed(guide)
        assert not wrong, "\n\n".join(wrong)
        setup = tomllib.loads(Path("senorita.toml").read_text(encoding="utf-8"))
    example = (EXAMPLE / "main.py").read_text(encoding="utf-8")
    assert statements(str(program)) == statements(example)
    assert setup == tomllib.loads((EXAMPLE / "senorita.toml").read_text(encoding="utf-8"))


def test_the_test_in_the_guide_is_that_of_the_example() -> None:
    [code] = re.findall(
        r"^```python\n# test_main\.py\n(.*?)^```$", GUIDE.read_text("utf-8"), re.M | re.S
    )
    tests = (EXAMPLE / "test_main.py").read_text(encoding="utf-8")
    for part in code.strip().split("\n\n\n"):
        assert part.startswith("import ") or part in tests


if __name__ == "__main__" and sys.argv[1:] == ["--write"]:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as made, working_in(Path(made)):
        now, program, wrong = followed(GUIDE.read_text(encoding="utf-8"))
    GUIDE.write_text(now, encoding="utf-8", newline="\n")
    main = EXAMPLE / "main.py"
    main.write_text(HEAD + str(program), encoding="utf-8", newline="\n")
    for arguments in (["check", "--fix", "-q"], ["format", "-q"]):
        subprocess.run([sys.executable, "-m", "ruff", *arguments, str(main)], check=True)
    print(*wrong, f"wrote {GUIDE}", f"wrote {main}", sep="\n\n")
