from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Response

from connector.api.deps import ContainerDep, UserContext
from connector.api.idempotency import idempotent_route
from connector.api.public.models import ConnectIn, ConnectOut

# The response holds the one-time OAuth state: kept only as long as the state lives (600 s), and stored sealed.
router = APIRouter(
    tags=["connect"], route_class=idempotent_route(ttl_seconds=600, seal_response=True)
)


@router.post("/apps/{app_id}/connect", response_model=ConnectOut)
async def connect(
    app_id: str,
    container: ContainerDep,
    ctx: UserContext,
    response: Response,
    body: Annotated[ConnectIn | None, Body()] = None,
) -> ConnectOut:
    """Start signing in to an app. The browser is sent to `authorize_url`; the app calls back later."""
    response.headers["Cache-Control"] = "no-store"
    result = await container.start_connect(ctx, app_id, body.return_to if body else None)
    return ConnectOut(authorize_url=result.url)


@router.post("/connections/{connection_id}/reconnect", response_model=ConnectOut)
async def reconnect(
    connection_id: UUID,
    container: ContainerDep,
    ctx: UserContext,
    response: Response,
    body: Annotated[ConnectIn | None, Body()] = None,
) -> ConnectOut:
    """Sign in again for a connection that needs it. The same connection comes back to `active`."""
    response.headers["Cache-Control"] = "no-store"
    result = await container.start_reconnect(ctx, connection_id, body.return_to if body else None)
    return ConnectOut(authorize_url=result.url)
