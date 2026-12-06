"""GET /connectors/v1/actions/{id}, POST .../approve and .../deny: the approval card (HLD flow 7).

The card is rendered by the frontend from the action id alone; everything it shows comes from here and never includes the
stored arguments. An unknown id and another user's id are the same 404. The POSTs are idempotent (24 h, Idempotency-Key):
the responses hold no secrets, so they are stored as they are.
"""

from uuid import UUID

from fastapi import APIRouter, Response

from connector.actions.use_cases import ActionView
from connector.api.deps import ContainerDep, UserContext
from connector.api.idempotency import IdempotentRoute
from connector.api.public.models import ActionOut

router = APIRouter(tags=["actions"], route_class=IdempotentRoute)


def _out(view: ActionView) -> ActionOut:
    return ActionOut(**vars(view))


@router.get("/actions/{action_id}", response_model=ActionOut)
async def get_action(
    action_id: UUID, container: ContainerDep, ctx: UserContext, response: Response
) -> ActionOut:
    response.headers["Cache-Control"] = "no-store"
    return _out(await container.get_action(ctx, action_id))


@router.post("/actions/{action_id}/approve", response_model=ActionOut)
async def approve_action(
    action_id: UUID, container: ContainerDep, ctx: UserContext, response: Response
) -> ActionOut:
    response.headers["Cache-Control"] = "no-store"
    return _out(await container.approve_action(ctx, action_id))


@router.post("/actions/{action_id}/deny", response_model=ActionOut)
async def deny_action(
    action_id: UUID, container: ContainerDep, ctx: UserContext, response: Response
) -> ActionOut:
    response.headers["Cache-Control"] = "no-store"
    return _out(await container.deny_action(ctx, action_id))
