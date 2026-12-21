"""Check the files of a release before they are published, and write its notes.

Usage::

    python .github/scripts/check_release.py <folder> [--sums FILE]
        [--tag vX.Y.Z --repo OWNER/NAME --notes FILE]

The release workflow runs it before it attests and publishes (M7 design,
step 5; docs/releases.md). It checks that the folder holds exactly the files
of a release, all of the version in ``pyproject.toml``: the wheels of
``WHEELS``, the source distribution and an SBOM per processor. ``--sums``
writes their SHA-256 checksums, in the format of ``sha256sum``. With
``--tag``, for a release, it also checks that the tag is ``v`` and that
version, and that the changelog has an entry for it with a date; ``--notes``
writes that entry, for the notes of the GitHub release.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

#: The wheels of a release: CPython 3.15 with the GIL and free-threaded, on
#: x86-64 and on arm64. It changes with the build matrix of release.yml.
WHEELS = (
    "cp315-cp315-win_amd64",
    "cp315-cp315t-win_amd64",
    "cp315-cp315-win_arm64",
    "cp315-cp315t-win_arm64",
)
#: The SBOMs, one per processor, as the release workflow names them.
SBOMS = ("x86-64", "arm64")


def expected_files(version: str) -> set[str]:
    """The names of the files of the release of ``version``."""
    names = {f"senorita-{version}-{tags}.whl" for tags in WHEELS}
    names |= {f"senorita-{version}-{arch}.cdx.json" for arch in SBOMS}
    names.add(f"senorita-{version}.tar.gz")
    return names


def checksums(folder: Path) -> str:
    """SHA-256 checksums of the files in ``folder``, as ``sha256sum`` writes them."""
    lines = []
    for path in sorted(folder.iterdir()):
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        lines.append(f"{digest}  {path.name}\n")
    return "".join(lines)


def changelog_entry(version: str) -> tuple[str | None, str]:
    """The changelog's entry for ``version``: ``(its text, "")`` if it is dated,
    else ``(None, what is wrong)``."""
    lines = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8").splitlines()
    heading = f"## [{version}]"
    starts = [i for i, line in enumerate(lines) if line.startswith(heading)]
    if not starts:
        return None, f"the changelog has no entry for {version}"
    start = starts[0]
    if not re.fullmatch(re.escape(heading) + r" - \d{4}-\d{2}-\d{2}", lines[start]):
        return None, f"the changelog's heading {lines[start]!r} has no date: write the release's"
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## [")), len(lines))
    return "\n".join(lines[start + 1 : end]).strip(), ""


def absolute_links(text: str, repo: str, tag: str) -> str:
    """Make the changelog's links to files of the repository absolute: in the
    notes of a release they would not resolve."""
    base = f"https://github.com/{repo}/blob/{tag}/"
    return re.sub(r"\]\((?!https?://|#)([^)\s]+)\)", lambda m: f"]({base}{m[1]})", text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("folder", type=Path, help="the files of the release")
    parser.add_argument("--sums", type=Path, help="write the files' SHA-256 checksums here")
    parser.add_argument("--tag", help="the tag of the release, such as v1.2.3")
    parser.add_argument("--repo", help="the repository, as OWNER/NAME (with --notes)")
    parser.add_argument("--notes", type=Path, help="write the release notes here")
    args = parser.parse_args(argv)
    if args.notes and not (args.tag and args.repo):
        parser.error("--notes needs --tag and --repo")

    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    version = project["project"]["version"]
    problems = []

    expected = expected_files(version)
    found = {path.name for path in args.folder.iterdir()}
    problems += [f"missing: {name}" for name in sorted(expected - found)]
    problems += [f"not expected: {name}" for name in sorted(found - expected)]

    if args.tag is not None:
        if args.tag != f"v{version}":
            problems.append(f"the tag {args.tag} is not v{version}, the version of pyproject.toml")
        entry, problem = changelog_entry(version)
        if entry is None:
            problems.append(problem)
        elif args.notes:
            guide = f"https://github.com/{args.repo}/blob/{args.tag}/docs/releases.md"
            check = f"How to check these files: [docs/releases.md]({guide})."
            notes = absolute_links(entry, args.repo, args.tag) + "\n\n" + check + "\n"
            args.notes.write_text(notes, encoding="utf-8")

    if problems:
        for problem in problems:
            print(f"error: {problem}")
        return 1
    for name in sorted(found):
        print(f"{(args.folder / name).stat().st_size:>12,}  {name}")
    print(f"the files of senorita {version} are complete")
    if args.sums:
        args.sums.write_text(checksums(args.folder), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
