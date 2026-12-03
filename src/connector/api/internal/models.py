"""Models for the internal routes (LLD 7.3). `ToolOut` maps one-to-one onto llm-service's `ToolSchema`
(name, description, parameters, when_to_use, when_not_to_use, user_description, user_selectable), plus app_id and risk."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class PingOut(BaseModel):
    caller: str


class ListToolsIn(BaseModel):
    user_id: UUID


class ToolOut(BaseModel):
    name: str
    app_id: str
    description: str
    parameters: dict[str, Any]
    when_to_use: str = ""
    when_not_to_use: str = ""
    user_description: str = ""
    user_selectable: bool = False
    risk: Literal["read", "write"]


class ListToolsOut(BaseModel):
    catalog_version: str
    tools: list[ToolOut]


class CallToolIn(BaseModel):
    user_id: UUID
    tool: str = Field(pattern=r"^[a-z0-9_-]{3,64}$")
    args: dict[str, Any] = Field(default_factory=dict)
    request_message_id: str | None = None
    conversation_id: str | None = None
    trace_id: str | None = None


class CallToolOk(BaseModel):
    status: Literal["ok"] = "ok"
    app_id: str
    tool: str
    content: str
    truncated: bool
    result_chars: int


class CallToolConfirm(BaseModel):
    """A write tool does not run at once: the user must approve it in the UI. Nothing has happened at the app yet."""

    status: Literal["confirmation_required"] = "confirmation_required"
    action_id: UUID
    app_id: str
    tool: str
    summary: str
    expires_at: datetime


class SummaryConnection(BaseModel):
    app_id: str
    status: Literal["active", "needs_reauth"]
    created_at: datetime
    last_used_at: datetime | None = None


class UserSummaryOut(BaseModel):
    connections: list[SummaryConnection]
