"""The identity of the current request, carried in a contextvar so use cases and log lines can see it without the
framework. The API middleware sets it; jobs and tests can set their own."""

from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class RequestContext:
    correlation_id: str
    user_id: UUID | None = (
        None  # from X-User-Id on gateway routes; None on internal and public-callback routes
    )
    trace_id: str | None = None
    caller: str | None = None  # the service name on /internal routes ("llm", "admin")


_current: ContextVar[RequestContext | None] = ContextVar("connector_request_context", default=None)


def set_context(ctx: RequestContext) -> None:
    _current.set(ctx)


def current_context() -> RequestContext | None:
    return _current.get()


def current_correlation_id() -> str | None:
    ctx = _current.get()
    return ctx.correlation_id if ctx else None
