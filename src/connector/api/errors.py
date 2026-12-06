"""Errors as application/problem+json (RFC 9457): {type, title, status, code, detail, correlation_id, retry_after?}.

ConnectorError renders with its own code and status. Validation errors list field paths only, never the submitted
values. DecryptError and any unexpected exception render as 500 INTERNAL with no detail; the log line and the
metrics say what happened.
"""

import re
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.responses import Response

from connector.platform.context import current_correlation_id
from connector.platform.errors import HIDDEN_FROM_CALLERS, ConnectorError, InvalidRequest

log = structlog.get_logger("connector.api")
PROBLEM = "application/problem+json"


def _title(code: str) -> str:
    return code.replace("_", " ").capitalize()


def problem_response(
    code: str,
    status: int,
    detail: str = "",
    *,
    title: str | None = None,
    retry_after: int | None = None,
    extra: dict[str, Any] | None = None,
    correlation_id: str | None = None,
) -> JSONResponse:
    body: dict[str, Any] = {
        "type": f"https://granthan.ai/errors/{code.lower().replace('_', '-')}",
        "title": title or _title(code),
        "status": status,
        "code": code,
        "detail": detail,
        "correlation_id": correlation_id or current_correlation_id(),
    }
    headers: dict[str, str] = {}
    if retry_after is not None:
        body["retry_after"] = retry_after
        headers["Retry-After"] = str(retry_after)
    if extra:
        body.update(extra)
    return JSONResponse(body, status_code=status, media_type=PROBLEM, headers=headers)


def internal_error_response() -> JSONResponse:
    return problem_response("INTERNAL", 500, "Something went wrong.", title="Internal error")


def _retry_after(exc: ConnectorError) -> int | None:
    value = exc.extra.get("retry_after")
    if value is None or isinstance(value, bool):
        return None
    try:
        return max(1, int(float(value) + 0.999))
    except (TypeError, ValueError):
        return None


def render(exc: ConnectorError) -> JSONResponse:
    if isinstance(exc, HIDDEN_FROM_CALLERS):
        log.error("hidden_error", error=type(exc).__name__, code=exc.code)
        return internal_error_response()
    retry = _retry_after(exc) if exc.retryable else None
    shown = {
        k: str(v) for k, v in exc.extra.items() if k == "action_id"
    }  # the one extra a caller may need (the first action)
    return problem_response(
        exc.code, exc.http_status, exc.detail, retry_after=retry, extra=shown or None
    )


_LOC = re.compile(r"[^A-Za-z0-9_.\[\]-]")


def _field_paths(exc: RequestValidationError) -> list[str]:
    paths = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err.get("loc", ()))
        paths.append(
            f"{_LOC.sub('?', loc)}: {err.get('type', 'invalid')}"
        )  # type of failure, never the value
    return paths


def install(app: FastAPI) -> None:
    @app.exception_handler(ConnectorError)
    async def _connector(_: Request, exc: ConnectorError) -> Response:
        return render(exc)

    @app.exception_handler(RequestValidationError)
    async def _invalid(_: Request, exc: RequestValidationError) -> Response:
        paths = _field_paths(exc)
        error = InvalidRequest("The request is not valid.")
        return problem_response(
            error.code, error.http_status, error.detail, extra={"errors": paths}
        )
