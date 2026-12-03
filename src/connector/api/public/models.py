"""Request and response models for the public routes (LLD 7.2). Responses never carry a credential field."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel


class AppOut(BaseModel):
    app_id: str
    name: str
    enabled: bool
    status: Literal["not_connected", "active", "needs_reauth"]
    connection_id: UUID | None = None
    account_label: str | None = None
    revoke_at_app: bool = (
        True  # false: also remove GranthanAI in the app's own settings after disconnecting
    )
    description: str = ""  # one short sentence for the Settings page
    icon: str = ""  # a plain key ("notion", "github") the frontend maps to a glyph
    manage_url: str | None = (
        None  # where the user removes the app's access; null: the frontend says it in words
    )


class AppsOut(BaseModel):
    catalog_version: str
    connections_used: int
    connections_allowed: (
        int | None
    )  # null = unlimited (limits_known true) or not known (limits_known false)
    limits_known: bool = (
        True  # false: billing was unreachable and nothing was cached; hide the count
    )
    apps: list[AppOut]


class ActionOut(BaseModel):
    """What the approval card shows. Never the arguments."""

    id: UUID
    status: Literal["pending", "approved", "denied", "expired", "done", "failed"]
    app_id: str
    app_name: str
    icon: str
    tool: str
    summary: str
    created_at: datetime
    expires_at: datetime
    decided_at: datetime | None = None
    error_code: str | None = None
    result_url: str | None = None  # a link on one of the app's own hosts, only when done
    result_excerpt: str | None = None  # the first 300 characters of the result, only when done


class ConnectionOut(BaseModel):
    id: UUID
    app_id: str
    app_name: str
    status: Literal["active", "needs_reauth"]
    account_label: str | None = None
    created_at: datetime
    last_used_at: datetime | None = None
    needs_reauth_since: datetime | None = None
    revoke_at_app: bool = True


class ConnectionsOut(BaseModel):
    connections: list[ConnectionOut]


class ConnectIn(BaseModel):
    return_to: str | None = None  # only /settings/connectors and below are honoured


class ConnectOut(BaseModel):
    authorize_url: str
