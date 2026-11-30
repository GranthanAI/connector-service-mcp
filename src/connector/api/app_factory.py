"""create_app(container): routers, middleware and lifespan. The container is built in wiring.py."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from connector.api.health import router as health_router
from connector.api.middleware.correlation import CorrelationMiddleware
from connector.wiring import Container


def create_app(container: Container) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await container.close()

    app = FastAPI(title="connector-service", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.container = container
    app.include_router(health_router)
    app.add_middleware(CorrelationMiddleware)
    return app
