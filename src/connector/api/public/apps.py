from fastapi import APIRouter, Response

from connector.api.deps import ContainerDep, UserContext
from connector.api.public.models import AppOut, AppsOut

router = APIRouter(tags=["apps"])


@router.get("/apps", response_model=AppsOut)
async def list_apps(container: ContainerDep, ctx: UserContext, response: Response) -> AppsOut:
    response.headers["Cache-Control"] = "no-store"
    assert ctx.user_id is not None
    view = await container.list_apps(ctx.user_id)
    return AppsOut(
        catalog_version=view.catalog_version,
        connections_used=view.connections_used,
        connections_allowed=view.connections_allowed,
        limits_known=view.limits_known,
        apps=[AppOut(**vars(a)) for a in view.apps],
    )
