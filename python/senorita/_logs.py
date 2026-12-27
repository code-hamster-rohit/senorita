"""What Senorita logs, and how to get it as JSON (M5 design, section 9).

Everything goes through the standard ``logging`` module, to loggers under
``senorita``; slow operations have their own, ``senorita.slow``. The facts of an
event are in the record's attribute ``senorita``, as a dict. Values from records
and queries are never among them, unless ``redact_literals`` is off.

::

    handler = logging.StreamHandler()
    handler.setFormatter(senorita.JsonFormatter())
    logging.getLogger("senorita").addHandler(handler)

A web application can mark what belongs to one request::

    @app.middleware("http")
    async def mark(request, call_next):
        senorita.request_id.set(request.headers.get("x-request-id"))
        return await call_next(request)
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from collections.abc import Mapping
from contextvars import ContextVar
from typing import Any

from ._query import Condition, Literal, Trusted, filter_spec

__all__ = ["JsonFormatter", "request_id"]

logger = logging.getLogger("senorita")
logger.addHandler(logging.NullHandler())  # silent until the application says otherwise
slow = logging.getLogger("senorita.slow")

#: Whatever an application sets here, for the time of a request or a job, is in
#: every line that is logged meanwhile.
request_id: ContextVar[str | None] = ContextVar("senorita.request_id", default=None)

_MAX_DEPTH = 6
_MAX_ITEMS = 20
_MAX_TEXT = 200


def log(
    level: int,
    event: str,
    message: str,
    *,
    to: logging.Logger = logger,
    exc_info: BaseException | None = None,
    **facts: Any,
) -> None:
    """Log ``message``, with ``event`` and ``facts`` for programs to read."""
    if not to.isEnabledFor(level):
        return
    fields = {"event": event, **facts}
    request = request_id.get()
    if request is not None:
        fields["request_id"] = request
    to.log(level, message, extra={"senorita": fields}, exc_info=exc_info, stacklevel=2)


class JsonFormatter(logging.Formatter):
    """One JSON object per line, for any logger: ``time`` (UTC), ``level``,
    ``logger``, ``message``, and Senorita's own facts::

        handler = logging.StreamHandler()
        handler.setFormatter(senorita.JsonFormatter())
        logging.getLogger("senorita").addHandler(handler)
    """

    def format(self, record: logging.LogRecord) -> str:
        time = _dt.datetime.fromtimestamp(record.created, _dt.UTC)
        line: dict[str, Any] = {
            "time": time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        request = request_id.get()
        if request is not None:
            line["request_id"] = request
        line.update(getattr(record, "senorita", {}))
        if record.exc_info:
            line["exception"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str, ensure_ascii=False)


def _name(name: object) -> str:
    text = str(name) if isinstance(name, str) else type(name).__name__
    return text if len(text) <= 80 else text[:77] + "..."


def shape(value: Any, values: bool = False, depth: int = 0) -> Any:
    """A filter or an update without its values: the fields, the operators, and
    the types of what they are compared with. ``values`` shows those too."""
    if isinstance(value, Condition):
        value = filter_spec(value)
    if isinstance(value, Trusted):
        value = value.operators
    if isinstance(value, Literal):
        value = value.value
    if isinstance(value, Mapping):
        if depth == _MAX_DEPTH:
            return "..."
        items = list(value.items())
        out = {_name(k): shape(v, values, depth + 1) for k, v in items[:_MAX_ITEMS]}
        if len(items) > _MAX_ITEMS:
            out["..."] = f"{len(items) - _MAX_ITEMS} more"
        return out
    if isinstance(value, (list, tuple)) and any(
        isinstance(v, (Mapping, Condition, Trusted)) for v in value[:_MAX_ITEMS]
    ):
        return [shape(v, values, depth + 1) for v in value[:_MAX_ITEMS]]
    if values:
        text = repr(value)
        return text if len(text) <= _MAX_TEXT else text[: _MAX_TEXT - 3] + "..."
    if isinstance(value, (list, tuple)):
        return f"{type(value).__name__} of {len(value)}"
    return type(value).__name__
