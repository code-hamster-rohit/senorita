"""What every answer has: an id, and errors that say enough, but not too much."""

import logging
import re
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import senorita

log = logging.getLogger("shop")


class RequestIds:
    """Gives every request an id, or keeps the one that a proxy gave it.

    The answer has it as ``X-Request-ID``, and every line logged meanwhile has
    it, too. It comes from outside and goes into the log, so it is checked.
    """

    ALLOWED = re.compile(r"[A-Za-z0-9_-]{1,64}")

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        given = Headers(scope=scope).get("x-request-id", "")
        request_id = given if self.ALLOWED.fullmatch(given) else uuid.uuid4().hex
        senorita.request_id.set(request_id)

        async def send_with_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)

        await self.app(scope, receive, send_with_id)


async def exists_already(request: Request, error: Exception) -> JSONResponse:
    return JSONResponse({"detail": "there is one already"}, 409)


async def not_now(request: Request, error: Exception) -> JSONResponse:
    """Too many changes of the same record, an operation that took too long, a full disk."""
    log.warning("%s: %s", type(error).__name__, error)
    return JSONResponse({"detail": "not possible now, try again"}, 503, {"Retry-After": "2"})


async def failed(request: Request, error: Exception) -> JSONResponse:
    """The server logs the error. RequestIds does not see this answer."""
    request_id = senorita.request_id.get() or ""
    return JSONResponse({"detail": "something went wrong"}, 500, {"X-Request-ID": request_id})


def add_to(app: FastAPI) -> None:
    app.add_middleware(RequestIds)
    app.add_exception_handler(senorita.DuplicateKeyError, exists_already)
    for error in (
        senorita.WriteConflict,
        senorita.ResourceLimitExceeded,
        senorita.ReadOnlyError,
        senorita.DiskFullError,
    ):
        app.add_exception_handler(error, not_now)
    app.add_exception_handler(Exception, failed)
