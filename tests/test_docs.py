"""The documents are true: their examples run, what they name exists, and
their links lead somewhere (M7, step 7)."""

import ast
import doctest
import importlib.util
import io
import json
import logging
import os
import re
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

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


# -- docs/from-pymongo.md

PYMONGO = ROOT / "docs" / "from-pymongo.md"


def plain(answer: Any) -> Any:
    """What both ways answer, in one form."""
    match answer:
        case int() | None:
            return answer
        case senorita.UpdateResult():
            return answer.matched_count
        case senorita.DeleteResult():
            return answer.deleted_count
        case dict():  # one record, or a number for each group
            return {name: value for name, value in answer.items() if name != "_id"}
    rows = [dict(row) for row in answer]
    if rows and all(len(row) == 2 and "_id" in row for row in rows):  # groups
        return {row.pop("_id"): next(iter(row.values())) for row in rows}
    return [plain(row) for row in rows]


def test_both_ways_do_the_same() -> None:
    compared, answered = 0, []
    for line, code in blocks(PYMONGO, "python"):
        ways = re.split(
            r"^# (pymongo|Senorita, the same way|Senorita, in short).*\n", code, flags=re.M
        )
        if len(ways) != 7 or "open_cluster" in code:
            continue
        stored: list[Any] = []
        answers: list[Any] = []
        for program in ways[4], ways[6]:
            cluster = senorita.open_cluster()
            shop = cluster["shop"]
            shop.create_collection("products", key="name")
            shop.products.add(
                [
                    {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
                    {"name": "Mug", "price": 8, "stock": 0, "tags": ["kitchen"]},
                    {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office"]},
                    {"name": "Pen", "price": 2, "stock": 50, "tags": ["office"]},
                ]
            )
            pieces = [("Mug", 4, True), ("Desk lamp", 3, True), ("Mug", 8, True), ("Mug", 1, False)]
            shop.orders.insert_many(
                [{"product": name, "pieces": n, "paid": paid} for name, n, paid in pieces]
            )
            if "sell(" in program:
                shop.products.where(name="Mug").update(stock=5)
            body = ast.parse(program).body
            last = body.pop()
            assert isinstance(last, ast.Expr)
            names = {"cluster": cluster, "shop": shop, "db": shop, "F": senorita.F}
            exec(compile(ast.Module(body, []), "from-pymongo.md", "exec"), names)
            answer = eval(compile(ast.Expression(last.value), "from-pymongo.md", "eval"), names)
            if "insert_one" not in code:  # which says what the new record is called
                answers.append(plain(answer))
            stored.append([plain(shop[name].find()) for name in ("products", "orders")])
        assert stored[0] == stored[1], f"line {line}"
        if answers:
            assert answers[0] == answers[1], f"line {line}"
            answered.append(answers[0])
        compared += 1
    assert compared == 8
    assert answered == [
        [
            {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
            {"name": "Pen", "price": 2, "stock": 50, "tags": ["office"]},
        ],
        [{"name": "Mug", "price": 8}],
        3,
        3,
        1,
        {"Desk lamp": 3, "Mug": 12},
    ]


def test_the_session_for_people_from_pymongo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    [(_, exported)] = blocks(PYMONGO, "json")
    (tmp_path / "products.json").write_text(exported, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    code = "\n".join(block for _, block in blocks(PYMONGO, "python") if ">>>" in block)
    test = doctest.DocTestParser().get_doctest(code, {}, PYMONGO.name, PYMONGO.name, 0)
    assert len(test.examples) >= 14
    output: list[str] = []
    result = doctest.DocTestRunner(optionflags=doctest.ELLIPSIS).run(test, out=output.append)
    assert result.failed == 0, "".join(output)


def test_the_names_that_people_from_pymongo_look_for() -> None:
    text = text_of(PYMONGO).partition("## What has another name")[2].partition("\n## ")[0]
    same, _, table = text.partition("| pymongo | Senorita |")
    named = re.findall(r"`(\w+)`", same)
    assert len(named) > 15
    for name in named:
        assert any(
            hasattr(place, name) for place in (senorita.Collection, senorita.UpdateResult, senorita)
        ), name
    rows = re.findall(r"^\| (.+) \| (.+) \|$", table, re.M)
    assert len(rows) > 12
    places = {
        "senorita": senorita,
        "cluster": senorita.Cluster,
        "Cluster": senorita.Cluster,
        "shop": senorita.Database,
    }
    for _, ours in rows[1:]:
        for code in re.findall(r"`([^`]+)`", ours):
            if code.startswith('"'):
                continue
            place, dot, name = re.match(r"(?:(\w+)(\.))?(\w+)", code).groups()  # type: ignore[union-attr]
            if not dot:
                all_places = (senorita, senorita.Cluster, senorita.Database, senorita.Collection)
                assert name in places or any(hasattr(place, name) for place in all_places), code
            elif name != "products":
                assert hasattr(places[place], name), code


# -- docs/fastapi.md


def test_the_service_in_the_fastapi_guide_is_that_of_the_example() -> None:
    """Its Python and its requests are in test_fastapi_guide.py."""
    [(_, code)] = blocks(ROOT / "docs" / "fastapi.md", "xml")
    assert code in text_of(ROOT / "examples" / "fastapi" / "service.xml")


# -- docs/operations.md

OPERATIONS = ROOT / "docs" / "operations.md"


def test_the_setup_the_migrations_and_the_doctor_of_the_operations_guide(tmp_path: Path) -> None:
    server, daily, expiring = [block for _, block in blocks(OPERATIONS, "toml")]
    assert daily.strip() in server.replace("     # another disk", "")
    setup = f"{server}\n{expiring}".replace("create = false", "create = true")
    for folder in ("D:/data/shop", "E:/backups/shop", "E:/archive"):
        assert folder in setup
        setup = setup.replace(folder, (tmp_path / folder[3:]).as_posix())
    # Without the line that encrypts: it would leave a key in the account of the tests.
    setup, encrypted = re.subn('key_provider = "keyring".*', 'encryption = "none"', setup)
    assert encrypted == 1
    (tmp_path / "senorita.toml").write_text(setup, encoding="utf-8")
    [migrations] = [code for _, code in blocks(OPERATIONS, "python") if "MIGRATIONS = [" in code]
    program = f"""
from senorita import db

db.orders.add([{{"n": 1}}, {{"n": 2, "status": "paid"}}])
db.customers.add([{{"first": "Ana", "last": "Diaz"}}, {{"name": "Ben Okoro"}}])
{migrations}
print([order.status for order in db.orders.all().sort("n")])
print([(customer.name, len(customer)) for customer in db.customers.all().sort("name")])
print([done.name for done in db.migrations()], db.migrate(MIGRATIONS))
print(db.sessions.list_indexes()[-1]["expire_after"])
"""
    assert printed_by(program, tmp_path) == [
        "['new', 'paid']",
        "[('Ana Diaz', 2), ('Ben Okoro', 2)]",
        "['a status for old orders', 'first and last name in one field'] []",
        "1800.0",
    ]
    assert len(senorita.list_backups(tmp_path / "backups/shop")) == 1

    shown = re.search(r"^```\n(\[warning\] .*?)^```", text_of(OPERATIONS), re.M | re.S)
    assert shown is not None
    with senorita.open_cluster(tmp_path / "new", encryption="none", create=True) as cluster:
        found = [re.sub(r"\d+", "0", str(finding)) for finding in cluster.doctor()]
    assert [line for line in re.sub(r"\d+", "0", shown[1]).splitlines() if line not in found] == []


def test_the_log_in_the_operations_guide(tmp_path: Path) -> None:
    slow, missing = [json.loads(block) for _, block in blocks(OPERATIONS, "json")]
    written = io.StringIO()
    handler = logging.StreamHandler(written)
    handler.setFormatter(senorita.JsonFormatter())
    logger = logging.getLogger("senorita")
    logger.addHandler(handler)
    token = senorita.request_id.set("7f3a")
    try:
        (tmp_path / "senorita.toml").write_text('[collections.orders]\nkey = "n"')
        with senorita.open(tmp_path, slow_query_threshold=1e-9, encryption="none") as db:
            db.orders.add([{"n": n, "customer": n % 900} for n in range(1800)])
            for n in range(10):
                list(db.orders.where(t"customer == {n}"))
            senorita.request_id.reset(token)
            db.cluster._metrics.hints.tell(db.cluster)
    finally:
        logger.removeHandler(handler)
    lines = [json.loads(line) for line in written.getvalue().splitlines()]
    [query] = [line for line in lines if line.get("operation") == "find"][-1:]
    [hint] = [line for line in lines if line.get("event") == "missing index"]
    assert list(slow) == list(query)
    assert list(missing) == list(hint)
    file = str(tmp_path / "senorita.toml")
    told = hint["message"].replace(file, "D:\\shop\\senorita.toml").replace("1,800", "84,000")
    assert told.replace("find 2.", "find 3.") == missing["message"]


def test_the_metrics_that_the_guides_name_exist(tmp_path: Path) -> None:
    data, archive = tmp_path / "data", tmp_path / "archive"
    with senorita.open_cluster(
        data, create=True, encryption="none", wal_archive=str(archive)
    ) as cluster:
        cluster["shop"]["products"].insert_one({})
        cluster.backup(tmp_path / "backup")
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
