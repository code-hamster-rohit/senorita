"""NDJSON export and import (plan section 8.14).

* Export reads the primary tree in ``_id`` order, in chunks: constant memory
  and linear time for any collection size. Each chunk is one consistent read,
  so a concurrent writer can never show half a batch; across chunks, every
  record is exported exactly once, as of the moment its chunk was read. A
  file path is written to ``<path>.partial`` first and renamed at the end; an
  interrupted export deletes it, so no truncated file is ever left behind.
* Import streams lines and inserts them in atomic batches. A failure says how
  many records were imported and the ``start_line`` that resumes after them.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any

from .. import ejson
from .._codec import decode_record
from .._query import literal
from ..errors import SenoritaError, ValidationError

if TYPE_CHECKING:
    from .collection import Collection

__all__ = ["ImportResult", "export_ndjson", "import_ndjson"]

_EXPORT_CHUNK = 1000
Target = str | os.PathLike[str] | IO[str]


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
            os.replace(partial, path)
        except BaseException:
            partial.unlink(missing_ok=True)  # never leave a half-written file behind
            raise
    else:
        yield target


@contextmanager
def _reader(source: Target) -> Iterator[IO[str]]:
    if isinstance(source, (str, os.PathLike)):
        with open(source, encoding="utf-8") as f:
            yield f
    else:
        yield source


def export_ndjson(coll: Collection, target: Target, filter: Any = None) -> int:
    """Write matching records as NDJSON in ``_id`` order; returns how many."""
    pred = coll._compile_filter(filter)
    written = 0
    with _writer(target) as out:
        lo: bytes | None = None
        while True:
            with coll._ctx._read() as snapshot:
                layout = coll._layout(snapshot)
                if layout is None:
                    break
                rows, lo = snapshot.chunk(layout.tree, lo, None, limit=_EXPORT_CHUNK)
            live = coll._live(pred, layout.expiring)
            for _, raw in rows:
                doc = decode_record(raw)
                if live(doc):
                    out.write(ejson.dumps(doc))
                    out.write("\n")
                    written += 1
            if lo is None:
                break
    return written


def import_ndjson(
    coll: Collection,
    source: Target,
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

    counts = {"inserted": 0, "replaced": 0}
    batch: list[tuple[int, dict[str, Any]]] = []

    def resume_note(exc: BaseException, line: int) -> None:
        done = counts["inserted"] + counts["replaced"]
        exc.add_note(
            f"{done} records were imported before line {line}; resume with start_line={line}"
        )

    def flush() -> None:
        if not batch:
            return
        if mode == "insert":
            try:
                coll.insert_many([record for _, record in batch])
            except SenoritaError as exc:  # the whole batch was rejected
                resume_note(exc, batch[0][0])
                raise
            counts["inserted"] += len(batch)
        else:
            for line, record in batch:
                key = coll._key  # as the last write saw it
                try:
                    if key in record:
                        result = coll.replace_one({key: literal(record[key])}, record, upsert=True)
                        counts["replaced" if result.upserted_id is None else "inserted"] += 1
                    else:
                        coll.insert_one(record)
                        counts["inserted"] += 1
                except SenoritaError as exc:
                    resume_note(exc, line)
                    raise
        batch.clear()

    line_no = start_line - 1
    coll._look()
    with _reader(source) as lines:
        for line_no, text in enumerate(lines, 1):
            if line_no < start_line or not text.strip():
                continue
            try:
                record = ejson.loads(text)
            except ValidationError as exc:
                flush()  # keep everything before the bad line
                error = ValidationError(f"line {line_no}: {exc}")
                resume_note(error, line_no)
                raise error from None
            batch.append((line_no, record))
            if len(batch) >= batch_size:
                flush()
        flush()
    return ImportResult(counts["inserted"], counts["replaced"], line_no)
