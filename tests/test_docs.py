"""The documents are true: their examples run, what they name exists, and
their links lead somewhere (M7, step 7)."""

import ast
import doctest
import importlib.util
import os
import re
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import senorita
from senorita import errors
from senorita._query import aggregate, filter

ROOT = Path(__file__).parent.parent
GUIDES = sorted([ROOT / "readme.md", *ROOT.glob("docs/*.md"), *ROOT.glob("examples/**/*.md")])
DOCUMENTS = [*GUIDES, ROOT / "CHANGELOG.md", *sorted(ROOT.glob("docs/design/*.md"))]

spec = importlib.util.spec_from_file_location("build_api", ROOT / "docs" / "build_api.py")
assert spec
assert spec.loader
build_api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build_api)


def text_of(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def name_of(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def blocks(path: Path, language: str) -> Iterator[tuple[int, str]]:
    """The code blocks of a document in this language, each with its line."""
    text = text_of(path)
    for match in re.finditer(rf"^( *)```{language}\n(.*?)^\1```", text, re.M | re.S):
        yield text.count("\n", 0, match.start()) + 1, textwrap.dedent(match[2])


def prose(path: Path) -> str:
    """The document without its code blocks."""
    return re.sub(r"^( *)```.*?^\1```$", "", text_of(path), flags=re.M | re.S)


# -- readme.md

README = ROOT / "readme.md"


def printed_by(program: str, folder: Path) -> list[str]:
    """What the program prints when it is run in this folder."""
    (folder / "program.py").write_text(program, encoding="utf-8")
    done = subprocess.run(
        [sys.executable, "program.py"],
        cwd=folder,
        env={name: value for name, value in os.environ.items() if "SENORITA_" not in name},
        capture_output=True,
        encoding="utf-8",
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.splitlines()


def test_the_quick_start_runs(tmp_path: Path) -> None:
    first, *others = [block for _, block in blocks(README, "python")]
    setup, _ = [block for _, block in blocks(README, "toml")]
    assert len(others) == 4
    for name, program in {"first": first, "others": "\n\n".join(others)}.items():
        folder = tmp_path / name
        folder.mkdir()
        if name == "others":
            setup = setup.replace("E:/backups", (tmp_path / "backups").as_posix())
            (folder / "senorita.toml").write_text(setup, encoding="utf-8")
        # Each print says in a comment what it writes.
        expected = re.findall(r"^ *print\(.*\)  # (.+)$", program, re.M)
        assert len(expected) == program.count("print(")
        assert printed_by(program, folder) == expected
    assert len(senorita.list_backups(tmp_path / "backups")) == 1


def test_the_configuration_in_the_readme_is_complete(tmp_path: Path) -> None:
    *_, (_, code) = blocks(README, "toml")
    file = tmp_path / "senorita.toml"
    file.write_text(code, encoding="utf-8")
    assert senorita.Config.load(file) == senorita.Config(), "these are the defaults"

    listed, section = set(), ""
    for line in code.splitlines():
        if found := re.match(r"\[(\w+)\]", line):
            section = found[1]
        elif found := re.match(r"(?:# )?(\w+) = ", line):
            listed.add((section, found[1]))
    known, section = set(), ""
    settings = text_of(ROOT / "docs" / "api.md").partition("## Settings")[2]
    for line in settings.partition("\n### Config\n")[0].splitlines():
        if found := re.match(r"### .*`\[(\w+)\]`", line):
            section = found[1]
        elif found := re.match(r"\| `(\w+)` \|", line):
            known.add((section, found[1]))
    assert listed == known


def test_the_tree_of_errors_in_the_readme_is_the_class_hierarchy() -> None:
    tree = text_of(README).partition("## Errors")[2]
    path, listed = ["SenoritaError"], {"SenoritaError"}
    for line in re.findall(r"^[ |`]+-- \w+", tree, re.M):
        depth, name = line.index("--") // 4 + 1, line.split()[-1]
        path[depth:] = [name]
        assert getattr(errors, name).__base__.__name__ == path[depth - 1], name
        listed.add(name)
    assert listed == set(errors.__all__) - {"SenoritaDeprecationWarning"}


# -- docs/api.md


def test_the_api_reference_is_current() -> None:
    written = text_of(ROOT / "docs" / "api.md")
    assert written == build_api.render(), "run: python docs/build_api.py"


def test_the_reference_is_for_users() -> None:
    """It is made of the docstrings, so this is about them."""
    found = re.search(r"readme|milestone|\bM[0-9]\b|senorita\._|docs/design", build_api.render())
    assert found is None, found


# -- docs/queries.md

QUERIES = ROOT / "docs" / "queries.md"


def test_the_examples_of_the_query_guide() -> None:
    code = "\n".join(block for _, block in blocks(QUERIES, "python"))
    test = doctest.DocTestParser().get_doctest(code, {}, "queries.md", "queries.md", 0)
    assert len(test.examples) > 50
    output: list[str] = []
    result = doctest.DocTestRunner(optionflags=doctest.ELLIPSIS).run(test, out=output.append)
    assert result.failed == 0, "".join(output)


def test_the_query_guide_names_every_operator_and_no_others() -> None:
    operator = r"\$[a-zA-Z]+"

    def known(module: str) -> set[str]:
        tree = ast.parse(text_of(ROOT / f"python/senorita/_query/{module}.py"))
        texts = (node.value for node in ast.walk(tree) if isinstance(node, ast.Constant))
        return {text for text in texts if isinstance(text, str) and re.fullmatch(operator, text)}

    refused = {*filter._LATER, *filter._NEVER}
    supported = known("filter") - refused | known("aggregate") - {*aggregate._LATER}
    supported |= known("update") | known("expr")
    refused |= {*aggregate._LATER}
    guide, _, missing = text_of(QUERIES).partition("## What is not there")
    assert supported - set(re.findall(operator, guide)) == set()
    assert refused - set(re.findall(operator, missing)) == set()
    # What the first columns of its tables name. "$price" is the example of a field.
    cells = " ".join(re.findall(r"^\|(.*?)\|", guide, re.M))
    assert set(re.findall(operator, cells)) - {"$price", "$size", "$ROOT"} <= supported


# -- docs/fastapi.md


def test_the_excerpts_of_the_fastapi_guide_are_in_the_example() -> None:
    """Each is in the file that the text named last."""
    path = ROOT / "docs" / "fastapi.md"
    lines = text_of(path).splitlines()
    count = 0
    for language in ("python", "xml"):
        for line, code in blocks(path, language):
            before = " ".join(lines[: line - 1])
            named = re.findall(r"\(\.\./(examples/[\w/.]+\.(?:py|xml))\)", before)[-1]
            source, size = text_of(ROOT / named).splitlines(), len(code.splitlines())
            parts = (source[at : at + size] for at in range(len(source) - size + 1))
            wanted = code.strip()
            assert any(textwrap.dedent("\n".join(part)).strip() == wanted for part in parts), (
                f"line {line} is not in {named}"
            )
            count += 1
    assert count > 10


# -- docs/operations.md


def test_the_metrics_that_the_guides_name_exist(tmp_path: Path) -> None:
    data, archive = tmp_path / "data", tmp_path / "archive"
    with senorita.open_cluster(
        data, create=True, encryption="none", wal_archive=str(archive)
    ) as cluster:
        cluster["shop"]["products"].insert_one({})
        deadline = time.monotonic() + 30
        while "archive" not in cluster.metrics():  # it starts in the background
            assert time.monotonic() < deadline
            time.sleep(0.02)
        metrics = set(re.findall(r"^# TYPE (\S+)", cluster.metrics_text(), re.M))
    for path in GUIDES:
        named = set(re.findall(r"\bsenorita_[a-z_]+[a-z]\b", prose(path)))
        assert named <= metrics, path.name


# -- all of them


@pytest.mark.parametrize("path", GUIDES, ids=name_of)
def test_python_examples_compile(path: Path) -> None:
    for line, code in blocks(path, "python"):
        if ">>>" in code or re.fullmatch(r"[\w.]+\(.*\)( -> .+)?\s*", code, re.S):
            continue  # a session, which runs, or a signature in the reference
        flags = ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
        # An excerpt can begin inside a function.
        code = re.sub(r"\b(return|yield)\b", "pass; ", code) if "examples/" in code else code
        compile(code, f"{path.name}, line {line}", "exec", flags)


def anchors(path: Path) -> set[str]:
    found: set[str] = set()
    for heading in re.findall(r"^#+ (.+)$", prose(path), re.M):
        anchor = name = build_api.anchor(re.sub(r"\[(.*?)\]\(.*?\)", r"\1", heading))
        number = 0
        while anchor in found:
            number += 1
            anchor = f"{name}-{number}"
        found.add(anchor)
    return found


@pytest.mark.parametrize("path", DOCUMENTS, ids=name_of)
def test_links_lead_somewhere(path: Path) -> None:
    broken = []
    for link in re.findall(r"\]\(([^)\s]+)\)", prose(path)):
        if re.match(r"[a-z]+:", link):
            continue
        file, _, anchor = link.partition("#")
        target = (path.parent / file).resolve() if file else path
        if not target.exists() or (anchor and anchor not in anchors(target)):
            broken.append(link)
    assert broken == []
