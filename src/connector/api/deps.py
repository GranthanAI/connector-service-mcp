"""FastAPI dependencies: the container, the request context, and per-route caller checks."""

from collections.abc import Callable
from typing import Annotated

from fastapi import Depends, Request

from connector.platform.context import RequestContext, current_context
from connector.platform.errors import ForbiddenCaller, Unauthenticated
from connector.platform.wiring import Container


def get_container(request: Request) -> Container:
    container: Container = request.app.state.container
    return container


def get_context() -> RequestContext:
    ctx = current_context()
    if ctx is None:
        raise Unauthenticated("No request context.")
    return ctx


def user_context() -> RequestContext:
    """A gateway route's context: the middleware has verified the secret and parsed X-User-Id."""
    ctx = get_context()
    if ctx.user_id is None:
        raise Unauthenticated("Missing or invalid credentials.")
    return ctx


def require_caller(*allowed: str) -> Callable[[], RequestContext]:
    """For /internal routes: the bearer token must belong to one of `allowed` (names from INTERNAL_SERVICE_TOKENS)."""

    def check() -> RequestContext:
        ctx = get_context()
        if ctx.caller is None:
            raise Unauthenticated("Missing or invalid credentials.")
        if ctx.caller not in allowed:
            raise ForbiddenCaller("This caller may not use this route.")
        return ctx

    return check


ContainerDep = Annotated[Container, Depends(get_container)]
UserContext = Annotated[RequestContext, Depends(user_context)]
