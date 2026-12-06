"""create_app(container): routers, middleware and lifespan. The container is built in platform/wiring.py.

Middleware, outermost first (LLD 7.1): Correlation (also the 500 INTERNAL safety net), BodyLimit, GatewayAuth,
ServiceAuth; then the exception handlers of the framework's ExceptionMiddleware.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from connector.api import errors
from connector.api.health import router as health_router
from connector.api.internal.ping import router as ping_router
from connector.api.internal.tools import router as tools_router
from connector.api.internal.users import router as users_router
from connector.api.middleware.body_limit import BodyLimitMiddleware
from connector.api.middleware.correlation import CorrelationMiddleware
from connector.api.middleware.gateway_auth import GatewayAuthMiddleware, parse_secrets
from connector.api.middleware.service_auth import ServiceAuthMiddleware, parse_tokens
from connector.api.public.actions import router as actions_router
from connector.api.public.apps import router as apps_router
from connector.api.public.connect import router as connect_router
from connector.api.public.connections import router as connections_router
from connector.api.public.oauth_callback import router as callback_router
from connector.platform.wiring import Container


def create_app(container: Container) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await container.startup()
        try:
            yield
        finally:
            await container.close()

    app = FastAPI(title="connector-service", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.container = container
    app.state.gateway_secrets = parse_secrets(container.settings.GATEWAY_SHARED_SECRET)
    app.state.service_tokens = parse_tokens(container.settings.INTERNAL_SERVICE_TOKENS)
    errors.install(app)

    app.include_router(health_router)
    app.include_router(apps_router, prefix="/connectors/v1")
    app.include_router(connections_router, prefix="/connectors/v1")
    app.include_router(connect_router, prefix="/connectors/v1")
    app.include_router(callback_router, prefix="/connectors/v1")
    app.include_router(actions_router, prefix="/connectors/v1")
    app.include_router(ping_router, prefix="/internal")
    app.include_router(tools_router, prefix="/internal/v1")
    app.include_router(users_router, prefix="/internal/v1")

    # add_middleware puts the last one added outermost
    app.add_middleware(ServiceAuthMiddleware)
    app.add_middleware(GatewayAuthMiddleware)
    app.add_middleware(BodyLimitMiddleware)
    app.add_middleware(CorrelationMiddleware)
    return app
