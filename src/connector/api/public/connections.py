from uuid import UUID

from fastapi import APIRouter, Response

from connector.api.deps import ContainerDep, UserContext
from connector.api.public.models import ConnectionOut, ConnectionsOut

router = APIRouter(tags=["connections"])


@router.get("/connections", response_model=ConnectionsOut)
async def list_connections(
    container: ContainerDep, ctx: UserContext, response: Response
) -> ConnectionsOut:
    response.headers["Cache-Control"] = "no-store"
    assert ctx.user_id is not None
    rows = await container.list_connections(ctx.user_id)
    return ConnectionsOut(connections=[ConnectionOut(**vars(r)) for r in rows])


@router.delete("/connections/{connection_id}", status_code=204)
async def disconnect(connection_id: UUID, container: ContainerDep, ctx: UserContext) -> Response:
    """Naturally idempotent: disconnecting twice answers 204 both times."""
    await container.disconnect(ctx, connection_id)
    return Response(status_code=204, headers={"Cache-Control": "no-store"})
