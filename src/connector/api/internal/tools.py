"""POST /internal/v1/tools/list and /tools/call: what llm-service uses. Caller `llm`. Errors are problem+json."""

from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Depends, Response

from connector.actions.use_cases import CallToolConfirm as ConfirmationRequired
from connector.api.deps import ContainerDep, require_caller
from connector.api.internal.models import (
    CallToolConfirm,
    CallToolIn,
    CallToolOk,
    ListToolsIn,
    ListToolsOut,
    ToolOut,
)
from connector.platform.context import RequestContext
from connector.platform.errors import RateLimited
from connector.tools.use_cases import CallToolCommand

router = APIRouter(tags=["internal"])
LlmCaller = Annotated[RequestContext, Depends(require_caller("llm"))]


@router.post("/tools/list", response_model=ListToolsOut)
async def list_tools(
    body: ListToolsIn, container: ContainerDep, _: LlmCaller, response: Response
) -> ListToolsOut:
    response.headers["Cache-Control"] = "no-store"
    decision = await container.rate_limiter.take("list_user", str(body.user_id))
    if not decision.allowed:
        raise RateLimited("too many tool-list requests", retry_after=decision.retry_after_s)
    view = await container.list_tools(body.user_id)
    return ListToolsOut(
        catalog_version=view.catalog_version,
        tools=[ToolOut(**asdict(t)) for t in view.tools],
    )


@router.post("/tools/call", response_model=CallToolOk | CallToolConfirm)
async def call_tool(
    body: CallToolIn, container: ContainerDep, ctx: LlmCaller, response: Response
) -> CallToolOk | CallToolConfirm:
    response.headers["Cache-Control"] = "no-store"
    ok = await container.call_tool(
        CallToolCommand(
            user_id=body.user_id,
            tool=body.tool,
            args=body.args,
            request_message_id=body.request_message_id,
            conversation_id=body.conversation_id,
            trace_id=body.trace_id or ctx.trace_id,
        )
    )
    if isinstance(ok, ConfirmationRequired):
        return CallToolConfirm(
            action_id=ok.action_id,
            app_id=ok.app_id,
            tool=ok.tool,
            summary=ok.summary,
            expires_at=ok.expires_at,
        )
    return CallToolOk(
        app_id=ok.app_id,
        tool=ok.tool,
        content=ok.content,
        truncated=ok.truncated,
        result_chars=ok.result_chars,
    )
