"""Events the service produces through the outbox (PHASES.md Contracts 5). The use case builds an OutboxEvent in the
same transaction as the state change; the adapter validates it against the strict schema and writes the outbox row.

The topic of each event is its event_type (connector.connected ...); the Kafka key is the user id.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

CONNECTED = "connector.connected"
DISCONNECTED = "connector.disconnected"
NEEDS_REAUTH = "connector.needs_reauth"
ACTION_DECIDED = "connector.action.decided"

DisconnectReason = Literal["user", "purge", "limit"]


@dataclass(frozen=True)
class OutboxEvent:
    event_type: str
    user_id: UUID
    event_id: UUID
    occurred_at: datetime
    correlation_id: str | None
    data: Mapping[str, Any] = field(default_factory=dict)


def connected(
    *,
    event_id: UUID,
    now: datetime,
    correlation_id: str | None,
    user_id: UUID,
    app_id: str,
    connection_id: UUID,
    reconnect: bool,
) -> OutboxEvent:
    data = {
        "user_id": user_id,
        "app_id": app_id,
        "connection_id": connection_id,
        "reconnect": reconnect,
    }
    return OutboxEvent(CONNECTED, user_id, event_id, now, correlation_id, data)


def disconnected(
    *,
    event_id: UUID,
    now: datetime,
    correlation_id: str | None,
    user_id: UUID,
    app_id: str,
    connection_id: UUID,
    reason: DisconnectReason,
) -> OutboxEvent:
    data = {"user_id": user_id, "app_id": app_id, "connection_id": connection_id, "reason": reason}
    return OutboxEvent(DISCONNECTED, user_id, event_id, now, correlation_id, data)


def needs_reauth(
    *,
    event_id: UUID,
    now: datetime,
    correlation_id: str | None,
    user_id: UUID,
    app_id: str,
    connection_id: UUID,
    reason: str,
) -> OutboxEvent:
    data = {"user_id": user_id, "app_id": app_id, "connection_id": connection_id, "reason": reason}
    return OutboxEvent(NEEDS_REAUTH, user_id, event_id, now, correlation_id, data)


def action_decided(
    *,
    event_id: UUID,
    now: datetime,
    correlation_id: str | None,
    user_id: UUID,
    action_id: UUID,
    app_id: str,
    tool: str,
    status: str,
) -> OutboxEvent:
    data = {
        "user_id": user_id,
        "action_id": action_id,
        "app_id": app_id,
        "tool": tool,
        "status": status,
    }
    return OutboxEvent(ACTION_DECIDED, user_id, event_id, now, correlation_id, data)
