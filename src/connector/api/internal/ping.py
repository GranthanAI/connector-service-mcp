from typing import Annotated

from fastapi import APIRouter, Depends, Response

from connector.api.deps import require_caller
from connector.api.internal.models import PingOut
from connector.platform.context import RequestContext

router = APIRouter(tags=["internal"])


@router.get("/ping", response_model=PingOut)
async def ping(
    ctx: Annotated[RequestContext, Depends(require_caller("llm", "admin"))], response: Response
) -> PingOut:
    """Any known caller. Used to check that a service token works."""
    response.headers["Cache-Control"] = "no-store"
    assert ctx.caller is not None
    return PingOut(caller=ctx.caller)
