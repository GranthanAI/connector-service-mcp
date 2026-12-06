"""Frozen DTOs that cross the ports (LLD 5.2). Secrets are held only as `Sealed` blobs; the few records that carry
plaintext (OAuthClient, OAuthStatePayload) hide it in their repr."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from connector.actions.domain import ActionStatus
from connector.connections.domain import ConnStatus
from connector.tools.domain.results import ContentPart


@dataclass(frozen=True)
class Sealed:
    """An encrypted value: the id of the key that sealed it, and nonce || ciphertext || tag."""

    key_id: str
    blob: bytes = field(repr=False)

    def __repr__(self) -> str:
        return f"Sealed(key_id={self.key_id!r}, blob=<{len(self.blob)} bytes>)"


@dataclass(frozen=True)
class ConnectionRecord:
    id: UUID
    user_id: UUID
    app_id: str
    status: ConnStatus
    catalog_version: str
    created_at: datetime
    account_label: str | None = None
    account_ref: str | None = None
    scopes: str | None = None
    last_used_at: datetime | None = None
    needs_reauth_since: datetime | None = None
    revoked_at: datetime | None = None
    oauth_client_id: str | None = (
        None  # the client this grant was issued to (None: the current static client)
    )
    first_authorized_at: datetime | None = None


@dataclass(frozen=True)
class CredentialRecord:
    """Sealed tokens. The table has one key_id per row, so both blobs must use the same key."""

    connection_id: UUID
    access_token: Sealed
    refresh_token: Sealed | None
    expires_at: datetime | None
    updated_at: datetime

    def __post_init__(self) -> None:
        if self.refresh_token is not None and self.refresh_token.key_id != self.access_token.key_id:
            raise ValueError("access and refresh tokens must be sealed with the same key")

    @property
    def key_id(self) -> str:
        return self.access_token.key_id


@dataclass(frozen=True)
class DeletedUserRecord:
    user_id: UUID
    event_id: str
    deleted_at: datetime
    purged_at: datetime | None = None


@dataclass(frozen=True)
class OAuthClientRecord:
    """A dynamically registered client as stored: the secret is sealed."""

    app_id: str
    client_id: str
    client_secret: Sealed | None
    source: str
    auth_server_meta: Mapping[str, Any]
    registered_at: datetime
    redirect_uris: tuple[str, ...] = ()
    issuer: str = ""
    is_current: bool = True
    broken_at: datetime | None = None


@dataclass(frozen=True)
class OAuthClient:
    """A client ready to use (static from settings, or registered). Plaintext secret: never logged."""

    app_id: str
    client_id: str
    client_secret: str | None = field(default=None, repr=False)
    source: str = "static"

    def __repr__(self) -> str:
        return (
            f"OAuthClient(app_id={self.app_id!r}, client_id={self.client_id!r}, client_secret=***)"
        )


@dataclass(frozen=True)
class AuthServerMeta:
    issuer: str
    authorization_endpoint: str
    token_endpoint: str
    registration_endpoint: str | None = None
    revocation_endpoint: str | None = None
    scopes_supported: tuple[str, ...] = ()


@dataclass(frozen=True)
class OAuthStatePayload:
    user_id: UUID
    app_id: str
    verifier: str = field(repr=False)
    return_to: str | None
    connection_id: UUID | None
    created_at: datetime

    def __repr__(self) -> str:
        return f"OAuthStatePayload(user_id={self.user_id}, app_id={self.app_id!r}, verifier=***)"


@dataclass(frozen=True)
class AccountLabel:
    label: str | None
    ref: str | None = None


@dataclass(frozen=True)
class ConnectionEventRecord:
    id: UUID
    connection_id: UUID
    user_id: UUID | None
    kind: str
    at: datetime
    details: Mapping[str, Any] = field(default_factory=dict)
    correlation_id: str | None = None


@dataclass(frozen=True)
class RemoteTool:
    name: str
    description: str
    input_schema: Mapping[str, Any]


@dataclass(frozen=True)
class RemoteResult:
    parts: tuple[ContentPart, ...]
    is_error: bool = False


@dataclass(frozen=True)
class ExposedTool:
    """One tool as llm-service sees it (matches its ToolSchema field names)."""

    name: str
    app_id: str
    description: str
    parameters: Mapping[str, Any]
    when_to_use: str = ""
    when_not_to_use: str = ""
    user_description: str = ""
    user_selectable: bool = False
    risk: str = "read"


@dataclass(frozen=True)
class ToolCallRecord:
    id: UUID
    at: datetime
    user_id: UUID | None
    connection_id: UUID | None
    app_id: str
    tool: str
    risk: str
    status: str  # ok | confirmation_required | <error code>
    latency_ms: int
    result_chars: int | None = None
    truncated: bool = False
    request_message_id: str | None = None
    trace_id: str | None = None


@dataclass(frozen=True)
class ActionRecord:
    """A pending write action as stored (Phase 9 table). Args and result are sealed."""

    id: UUID
    user_id: UUID
    connection_id: UUID
    tool: str
    args: Sealed
    summary: str
    status: ActionStatus
    created_at: datetime
    expires_at: datetime
    result: Sealed | None = None
    error_code: str | None = None
    request_message_id: str | None = None
    conversation_id: str | None = None
    decided_at: datetime | None = None
    forced_args_applied: bool = False
    result_url: str | None = None
    call_started_at: datetime | None = None  # set just before the write request is sent


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    retry_after_s: float = 0.0


@dataclass(frozen=True)
class OutboxRecord:
    topic: str
    key: str
    event_type: str
    payload: bytes = field(repr=False)
    headers: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class OutboxRow:
    id: int
    record: OutboxRecord
    created_at: datetime | None = None


class JobStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    DEAD = "dead"


@dataclass(frozen=True)
class JobRecord:
    id: int
    kind: str
    payload: Mapping[str, Any]
    run_at: datetime
    status: JobStatus
    attempts: int
    max_attempts: int
    dedupe_key: str | None = None
    payload_sealed: Sealed | None = None
    locked_until: datetime | None = None
    last_error: str | None = None


@dataclass(frozen=True)
class IdemNew:
    pass


@dataclass(frozen=True)
class IdemReplay:
    status_code: int
    response: Mapping[str, Any]


@dataclass(frozen=True)
class IdemInProgress:
    pass


@dataclass(frozen=True)
class IdemMismatch:
    """The same key was used with a different request body."""


IdemBegin = IdemNew | IdemReplay | IdemInProgress | IdemMismatch
