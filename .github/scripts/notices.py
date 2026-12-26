"""Write ``THIRD-PARTY-NOTICES.txt``: whose code is compiled into the wheels, and
the notices that its licenses ask for.

Usage::

    python .github/scripts/notices.py            # writes the file
    python .github/scripts/notices.py --check    # fails if it is out of date

CI runs the check (ci.yml, job ``audit``). Write the file again after a change of
the crates that Senorita uses. It needs cargo, which brings their sources, and
looks into them:

- A crate that may be used under the Apache License 2.0 is only named: that is
  Senorita's own license, whose text is there already.
- Another one brings its MIT license, with the names of its authors.
- A license deeper in a crate's folders, or a NOTICE, is for code that the crate
  has from somebody else, and comes along too.

A license that it does not know stops it: somebody has to read that one first.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
FILE = ROOT / "THIRD-PARTY-NOTICES.txt"

#: What the wheels are built for.
TARGETS = ("x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc")
#: The names of files and folders with licenses.
LICENSES = re.compile(r"(un)?licen[cs]e|copying|copyright|notice", re.IGNORECASE)
RUST = "Rust's standard library"

BEGINNING = """\
Senorita is licensed under the Apache License 2.0, whose text is in the file
LICENSE. The extension module in its wheels, senorita/_core.*.pyd, also holds
compiled code of the projects below.

These are used under the Apache License 2.0 as well:
"""
MIDDLE = """\
The licenses of the others, and of some parts of those above, ask for these
notices:
"""


def crates() -> list[dict[str, Any]]:
    """The crates of others that are compiled into the extension, for any of the
    targets: not those that only build or test it, and no macros."""
    found: dict[str, dict[str, Any]] = {}
    for target in TARGETS:
        command = ["cargo", "metadata", "--format-version=1", "--locked"]
        command.append(f"--filter-platform={target}")
        done = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, check=True)
        graph = json.loads(done.stdout)
        packages = {package["id"]: package for package in graph["packages"]}
        needs = {node["id"]: node["deps"] for node in graph["resolve"]["nodes"]}
        todo = [key for key, package in packages.items() if package["name"] == "senorita-python"]
        linked: set[str] = set()
        while todo:
            key = todo.pop()
            if key in linked or any("proc-macro" in t["kind"] for t in packages[key]["targets"]):
                continue
            linked.add(key)
            for need in needs[key]:
                if any(kind["kind"] is None for kind in need["dep_kinds"]):
                    todo.append(need["pkg"])
        # Senorita's own have no source: they are folders of this repository.
        found |= {key: packages[key] for key in linked if packages[key]["source"]}
    return sorted(found.values(), key=lambda package: package["name"])


def read(path: Path) -> str:
    lines = path.read_text(encoding="utf-8").splitlines()
    return "\n".join(line.rstrip() for line in lines).strip()


def licenses(package: dict[str, Any]) -> set[str]:
    """Those that the crate can be used under: any one of them."""
    named = package["license"] or "one that Cargo.toml does not name"
    choices = set(re.split(r"\s+OR\s+|/", named))
    if not choices & {"Apache-2.0", "MIT"}:
        raise SystemExit(f"{package['name']}: read its license, {named}, and then see {__file__}")
    return choices


def texts(package: dict[str, Any]) -> Iterator[tuple[str, str]]:
    """The notices that a crate asks for: what each one is about, and its text."""
    name, folder = package["name"], Path(package["manifest_path"]).parent
    files = [path.relative_to(folder) for path in sorted(folder.rglob("*")) if path.is_file()]
    files = [file for file in files if file.suffix not in {".rs", ".c", ".h", ".py"}]
    files = [file for file in files if any(LICENSES.match(part) for part in file.parts)]
    own = {file: read(folder / file) for file in files if len(file.parts) == 1}
    if "Apache-2.0" not in licenses(package):
        mit = [text for text in own.values() if "Permission is hereby granted" in text]
        if len(mit) != 1:
            raise SystemExit(f"{name}: which of {[*map(str, own)]} is its MIT license?")
        yield name, mit[0]
    for file, text in own.items():
        if file.name.upper().startswith("NOTICE"):
            yield name, text
    for file in files:
        if file not in own and (text := read(folder / file)) not in own.values():
            yield f"{name} ({file.parent.as_posix()})", text


def notices() -> str:
    """What the file has to say."""
    asked: dict[str, list[str]] = {}
    links = {}
    for package in crates():
        if "Apache-2.0" in licenses(package):
            links[package["name"]] = package["repository"] or package["homepage"]
        for about, text in texts(package):
            asked.setdefault(text, []).append(about)
    # Rust's own COPYRIGHT-library.html says so: Apache-2.0 or MIT, but for one folder.
    links[RUST] = "https://github.com/rust-lang/rust"
    command = ["rustc", "--print", "sysroot"]
    done = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, text=True, check=True)
    unicode = Path(done.stdout.strip()) / "share/doc/rust/licenses/Unicode-3.0.txt"
    asked.setdefault(read(unicode), []).append(f"{RUST} (library/core/src/unicode)")

    width = max(map(len, links))
    parts = [BEGINNING, *(f"    {name:{width}}  {link}" for name, link in links.items())]
    parts += ["", MIDDLE.rstrip()]
    for text, names in sorted(asked.items(), key=lambda pair: pair[1]):
        parts += ["", "-" * 78, "", f"For {', '.join(names)}:", "", text]
    return "\n".join(parts) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="only see whether it is up to date")
    args = parser.parse_args(argv)
    now = notices()
    if not args.check:
        FILE.write_text(now, encoding="utf-8", newline="\n")
    elif not FILE.is_file() or FILE.read_text(encoding="utf-8") != now:
        print(f"error: {FILE.name} is out of date: run python .github/scripts/notices.py")
        return 1
    print(f"{FILE.name} is up to date")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
