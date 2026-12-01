"""Kafka event schemas. Produced events are strict (`extra="forbid"`); consumed events are read leniently
(`extra="ignore"`). Envelope: event_type, schema_version "1.0", event_id (UUIDv7), occurred_at, correlation_id,
producer "connector-service"."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

PRODUCER = "connector-service"
SCHEMA_VERSION = "1.0"


class Envelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: str
    schema_version: Literal["1.0"] = "1.0"
    event_id: UUID
    occurred_at: datetime
    correlation_id: str | None = None
    producer: Literal["connector-service"] = "connector-service"


class ConnectorConnected(Envelope):
    event_type: Literal["connector.connected"] = "connector.connected"
    user_id: UUID
    app_id: str
    connection_id: UUID
    reconnect: bool


class ConnectorDisconnected(Envelope):
    event_type: Literal["connector.disconnected"] = "connector.disconnected"
    user_id: UUID
    app_id: str
    connection_id: UUID
    reason: Literal["user", "purge", "limit"]


class ConnectorNeedsReauth(Envelope):
    event_type: Literal["connector.needs_reauth"] = "connector.needs_reauth"
    user_id: UUID
    app_id: str
    connection_id: UUID
    reason: str


class ConnectorToolCalled(Envelope):
    event_type: Literal["connector.tool.called"] = "connector.tool.called"
    user_id: UUID | None
    app_id: str
    tool: str
    risk: Literal["read", "write"]
    status: str
    latency_ms: int
    request_message_id: str | None = None


class ConnectorActionDecided(Envelope):
    event_type: Literal["connector.action.decided"] = "connector.action.decided"
    user_id: UUID
    action_id: UUID
    app_id: str
    tool: str
    status: str


EVENT_MODELS: dict[str, type[Envelope]] = {
    m.model_fields["event_type"].default: m
    for m in (
        ConnectorConnected,
        ConnectorDisconnected,
        ConnectorNeedsReauth,
        ConnectorToolCalled,
        ConnectorActionDecided,
    )
}


class UserDeleted(BaseModel):
    """auth-service's user.deleted (schema 1.0, key = user id). Read leniently: unknown fields are ignored."""

    model_config = ConfigDict(extra="ignore")

    event_type: Literal["user.deleted"] = "user.deleted"
    schema_version: str
    event_id: str
    occurred_at: datetime | str | None = (
        None  # auth-service sends "YYYY-MM-DDTHH:MM:SSZ"; pydantic reads the "Z"
    )
    user_id: UUID
    correlation_id: str | None = None
    producer: str | None = None


def event_json_schemas() -> dict[str, Any]:
    """The JSON Schema of every produced and consumed event (contracts/events.schema.json)."""
    out: dict[str, Any] = {
        name: model.model_json_schema() for name, model in sorted(EVENT_MODELS.items())
    }
    out["user.deleted"] = UserDeleted.model_json_schema()
    out["connector.dlq"] = DlqMessage.model_json_schema()
    return out


class DlqMessage(BaseModel):
    """What goes to connector.dlq when a consumed message cannot be processed. The payload is kept (base64) so it
    can be replayed; the error text is short and never contains payload values."""

    model_config = ConfigDict(extra="forbid")

    original_topic: str
    partition: int
    offset: int
    key: str | None
    payload_b64: str
    error_type: str
    error_message: str
    failed_at: datetime
    attempts: int
