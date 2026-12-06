"""GET /internal/v1/users/{user_id}/summary: a support view of one user's connections (no tokens, no content). Caller `admin`."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response

from connector.api.deps import ContainerDep, require_caller
from connector.api.internal.models import SummaryConnection, UserSummaryOut
from connector.platform.context import RequestContext

router = APIRouter(tags=["internal"])
AdminCaller = Annotated[RequestContext, Depends(require_caller("admin"))]


@router.get("/users/{user_id}/summary", response_model=UserSummaryOut)
async def user_summary(
    user_id: UUID, container: ContainerDep, _: AdminCaller, response: Response
) -> UserSummaryOut:
    response.headers["Cache-Control"] = "no-store"
    rows = await container.list_connections(user_id)
    return UserSummaryOut(
        connections=[
            SummaryConnection(
                app_id=r.app_id,
                status=r.status,  # type: ignore[arg-type]
                created_at=r.created_at,
                last_used_at=r.last_used_at,
            )
            for r in rows
        ]
    )
