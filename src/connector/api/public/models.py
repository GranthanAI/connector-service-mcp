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


class AppsOut(BaseModel):
    catalog_version: str
    connections_used: int
    connections_allowed: int | None  # null = unlimited
    apps: list[AppOut]


class ConnectionOut(BaseModel):
    id: UUID
    app_id: str
    app_name: str
    status: Literal["active", "needs_reauth"]
    account_label: str | None = None
    created_at: datetime
    last_used_at: datetime | None = None
    needs_reauth_since: datetime | None = None


class ConnectionsOut(BaseModel):
    connections: list[ConnectionOut]
