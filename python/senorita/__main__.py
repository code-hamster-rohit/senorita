"""``python -m senorita init`` writes a setup file, ``senorita.toml``, with comments
(M7 design, step 7b)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import __version__
from ._client._setup import CONFIG_FILE

_SETUP = """\
# The setup of the database that a program gets with:  from senorita import db
# Each line can be left out. All that can be said here is described in
# https://github.com/code-hamster-rohit/senorita/blob/main/docs/api.md#the-setup-file

[database]
folder = "data"                    # where the records are kept, next to this file

# --- What the collections need. To use a line, delete the # before it. ---

# [collections.products]
# key = "name"                     # finds a product by its name; cannot change later
# index = ["price", "tags"]        # searching and sorting by these is fast
# unique = ["barcode"]             # no two products can have the same one

# [collections.sessions]
# expire = { last_seen = "30m" }   # a session is deleted 30 minutes after last_seen

# --- Copies of the database, made while the program runs. Best on another disk. ---

# [backup]
# folder = "E:/backups"
# every = "1d"

[security]
encryption = "none"                # whoever gets the files can read them
# For a new database that only opens for this Windows account, take this line instead:
# key_provider = "keyring"
"""

_NEXT = """\
A program can use the database now:

    from senorita import db

    db.products.add(name="Desk lamp", price=35)
    db.products.show()
"""


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m senorita")
    parser.add_argument("--version", action="version", version=f"senorita {__version__}")
    commands = parser.add_subparsers(title="commands", metavar="command", required=True)
    init = commands.add_parser(
        "init",
        help=f"write a setup file, {CONFIG_FILE}, into this folder",
        description=f"Writes a setup file, {CONFIG_FILE}, with comments. An existing one stays.",
    )
    init.add_argument(
        "folder", nargs="?", default=".", type=Path, help="where to; without it, into this folder"
    )
    init.set_defaults(run=lambda chosen: write_setup(chosen.folder))
    chosen = parser.parse_args(arguments)
    return int(chosen.run(chosen))


def write_setup(folder: Path) -> int:
    """Write a setup file into ``folder``. Returns the exit code."""
    file = folder.absolute() / CONFIG_FILE
    try:
        with file.open("x", encoding="utf-8") as out:  # never over an existing one
            out.write(_SETUP)
    except FileExistsError:
        print(f"{file} is there already, and stays as it is", file=sys.stderr)
        return 1
    except OSError as error:
        print(f"{file} cannot be written: {error.strerror}", file=sys.stderr)
        return 1
    print(f"wrote {file}\n\n{_NEXT}", end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
