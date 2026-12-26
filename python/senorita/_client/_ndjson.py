"""NDJSON export and import (plan section 8.14).

* Export reads the primary tree in ``_id`` order, in chunks: constant memory
  and linear time for any collection size. All of it is read from one snapshot,
  so it holds the records as they were at one moment. A file path is written to
  ``<path>.partial`` first and renamed at the end; an interrupted export deletes
  it, so no truncated file is ever left behind.
* Import streams lines and inserts them in atomic batches. A failure says which
  line it was, how many records were imported, and the ``start_line`` that
  resumes after them.
"""

from __future__ import annotations

import codecs
import io
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any

from .. import ejson
from .._codec import decode_record
from .._files import patiently
from ..errors import SenoritaError, ValidationError

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["ImportResult", "export_ndjson", "import_ndjson"]

_EXPORT_CHUNK = 1000
_UTF_16 = (codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)
_END: Any = object()
Target = str | os.PathLike[str] | IO[str]
Source = str | os.PathLike[str] | IO[str] | IO[bytes] | Iterable[str | bytes]


@dataclass(frozen=True, slots=True)
class ImportResult:
    """What ``import_ndjson()`` did."""

    #: How many records were inserted.
    inserted: int
    #: How many replaced one with the same ``_id`` (``mode="replace"``).
    replaced: int
    #: The number of the last line that was read.
    lines: int


@contextmanager
def _writer(target: Target) -> Iterator[IO[str]]:
    if isinstance(target, (str, os.PathLike)):
        path = Path(target)
        partial = path.with_name(path.name + ".partial")
        try:
            with open(partial, "w", encoding="utf-8", newline="\n") as out:
                yield out
                out.flush()
                os.fsync(out.fileno())  # or a power loss could leave the name without the text
            patiently(lambda: os.replace(partial, path))
        except BaseException:
            partial.unlink(missing_ok=True)  # never leave a half-written file behind
            raise
    else:
        yield target


@contextmanager
def _reader(source: Source) -> Iterator[Iterable[str | bytes]]:
    if not isinstance(source, (str, os.PathLike)):
        yield source
        return
    with open(source, "rb") as file:
        if file.peek(2)[:2] in _UTF_16:
            raise ValidationError(
                f"{source} is UTF-16 text, and not UTF-8. If Windows PowerShell has written what "
                "a program prints into it (with >), letters like é are wrong by now: let it "
                "write the file itself, as mongoexport does with --out. If the text is right, pass "
                "open(path, encoding='utf-16')"
            )
        # What is not UTF-8 is found line by line, in _text().
        with io.TextIOWrapper(file, "utf-8", errors="surrogateescape") as lines:
            yield lines


def _text(line: str | bytes) -> str:
    try:
        if isinstance(line, bytes):
            return line.decode("utf-8")
        if not line.isascii():
            line.encode("utf-8")  # bytes that are not UTF-8 are half surrogate pairs here
    except UnicodeError:
        raise ValidationError("it is not UTF-8 text") from None
    return line


def export_ndjson(coll: Collection, target: Target, filter: Any = None) -> int:
    """Write matching records as NDJSON in ``_id`` order; returns how many."""
    pred = coll._compile_filter(filter)
    written = 0
    with _writer(target) as out, coll._ctx._read() as snapshot:
        layout = coll._layout(snapshot)
        if layout is None:
            return 0
        live = coll._live(pred, layout.expiring)
        lo: bytes | None = None
        while True:
            rows, lo = snapshot.chunk(layout.tree, lo, None, limit=_EXPORT_CHUNK)
            for _, raw in rows:
                doc = decode_record(raw)
                if live(doc):
                    out.write(ejson.dumps(doc) + "\n")
                    written += 1
            if lo is None:
                return written


def import_ndjson(
    coll: Collection,
    source: Source,
    *,
    batch_size: int = 1000,
    mode: str = "insert",
    start_line: int = 1,
) -> ImportResult:
    """Insert records from NDJSON. ``mode="replace"`` overwrites by the key (``_id``)."""
    if mode not in ("insert", "replace"):
        raise ValidationError("mode must be 'insert' or 'replace'")
    for name, value in (("batch_size", batch_size), ("start_line", start_line)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValidationError(f"{name} must be a positive int")

    imported = replaced = 0
    number = 0  # of the last line that was read
    batch: list[tuple[int, dict[str, Any]]] = []

    def resume_note(exc: BaseException, line: int, about: str = "") -> None:
        exc.add_note(
            f"{about}{imported} records were imported before line {line}; resume with "
            f"start_line={line}"
        )

    def flush() -> None:
        nonlocal imported, replaced
        if not batch:
            return
        records = [record for _, record in batch]
        try:
            if mode == "insert":
                coll._insert(records)
            else:
                replaced += coll._insert_or_replace(records)
        except SenoritaError as exc:  # the whole batch was rejected
            wrong = " and ".join(str(batch[n][0]) for n in exc._at)
            resume_note(exc, batch[0][0], f"It is about line {wrong}. " if wrong else "")
            raise
        imported += len(batch)
        batch.clear()

    def read(lines: Iterable[str | bytes]) -> Iterator[Any]:
        nonlocal number
        for number, line in enumerate(lines, 1):
            if number >= start_line:
                text = _text(line)
                if number == 1:
                    text = text.removeprefix("\ufeff")  # the mark of an editor
                if text.strip():
                    yield ejson.loads(text)

    coll._look()
    with _reader(source) as lines:
        records = read(lines)
        while True:
            try:
                record = next(records, _END)
            except ValidationError as exc:
                flush()  # keep everything before the bad line
                error = ValidationError(f"line {number}: {exc}")
                resume_note(error, number)
                raise error from None
            except UnicodeError as exc:  # the source is an open file, which reads many lines ahead
                flush()
                error = ValidationError(f"line {number + 1} or one soon after it: {exc}")
                resume_note(error, number + 1)
                raise error from None
            if record is _END:
                break
            batch.append((number, record))
            if len(batch) >= batch_size:
                flush()
        flush()
    return ImportResult(imported - replaced, replaced, number)
