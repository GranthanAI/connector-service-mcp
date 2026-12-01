"""Every port the use cases depend on (LLD 5.1). Adapters implement them; tests/fakes/ports.py implements them in
memory. `app/` imports nothing from adapters, sqlalchemy, redis or cryptography."""

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from types import TracebackType
from typing import Any, Protocol, Self
from uuid import UUID

from connector.app.events import OutboxEvent
from connector.app.records import (
    AccountLabel,
    ActionRecord,
    AuthServerMeta,
    ConnectionEventRecord,
    ConnectionRecord,
    CredentialRecord,
    ExposedTool,
    IdemBegin,
    JobRecord,
    OAuthClient,
    OAuthClientRecord,
    OAuthStatePayload,
    OutboxRecord,
    OutboxRow,
    RateDecision,
    RemoteResult,
    RemoteTool,
    Sealed,
    ToolCallRecord,
)
from connector.domain.catalog import AppSpec
from connector.domain.connection import ConnStatus
from connector.domain.limits import PlanLimits
from connector.domain.tokens import TokenSet


class Clock(Protocol):
    def now(self) -> datetime:
        """Timezone-aware UTC."""
        ...


class Probe(Protocol):
    """A readiness check: returns when the dependency works, raises when it does not."""

    async def __call__(self) -> None: ...


class IdGenerator(Protocol):
    def new(self) -> UUID:
        """UUIDv7."""
        ...


class SecretCipher(Protocol):
    def encrypt(self, plaintext: bytes, aad: bytes) -> Sealed: ...
    def decrypt(self, sealed: Sealed, aad: bytes) -> bytes:
        """Raises DecryptError (no detail about keys) for a wrong key, AAD or tampered blob."""
        ...

    def current_key_id(self) -> str: ...


# --- repositories (all take part in the caller's transaction) ---


class ConnectionRepo(Protocol):
    async def get(self, conn_id: UUID, *, for_update: bool = False) -> ConnectionRecord | None: ...
    async def get_live(self, user_id: UUID, app_id: str) -> ConnectionRecord | None: ...
    async def list_for_user(self, user_id: UUID, *, live_only: bool) -> list[ConnectionRecord]: ...
    async def insert(self, rec: ConnectionRecord) -> None:
        """Raises AlreadyConnected when the user already has a live connection to the app."""
        ...

    async def update_status(self, conn_id: UUID, status: ConnStatus, at: datetime) -> None: ...
    async def update_account(
        self, conn_id: UUID, label: str | None, ref: str | None, scopes: str | None
    ) -> None: ...
    async def touch(self, conn_ids: Sequence[UUID], at: datetime) -> None:
        """last_used_at, batched."""
        ...

    async def update_grant(
        self, conn_id: UUID, oauth_client_id: str | None, first_authorized_at: datetime
    ) -> None: ...
    async def refresh_candidates(
        self, *, used_since: datetime, expiring_before: datetime, idle_before: datetime, limit: int
    ) -> list[ConnectionRecord]: ...


class CredentialRepo(Protocol):
    async def get(self, conn_id: UUID, *, for_update: bool = False) -> CredentialRecord | None: ...
    async def upsert(self, rec: CredentialRecord) -> None: ...
    async def delete(self, conn_id: UUID) -> None: ...
    def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[CredentialRecord]]:
        """Rows sealed with `key_id`, `batch` at a time (for re-encryption)."""
        ...


class OAuthClientRepo(Protocol):
    async def get(self, app_id: str) -> OAuthClientRecord | None:
        """The app's current client."""
        ...

    async def get_by_id(self, app_id: str, client_id: str) -> OAuthClientRecord | None: ...
    async def list_for_app(self, app_id: str) -> list[OAuthClientRecord]: ...
    async def upsert(self, rec: OAuthClientRecord) -> None: ...
    async def set_current(self, app_id: str, client_id: str) -> None: ...
    async def mark_broken(self, app_id: str, client_id: str, at: datetime) -> None: ...
    def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[OAuthClientRecord]]: ...


class ConnectionEventRepo(Protocol):
    async def insert(self, rec: ConnectionEventRecord) -> None: ...
    async def list_for_connection(
        self, conn_id: UUID, limit: int
    ) -> list[ConnectionEventRecord]: ...


class ToolCallRepo(Protocol):
    async def insert_many(self, rows: Sequence[ToolCallRecord]) -> None:
        """One multi-row INSERT into the monthly-partitioned, insert-only tool_calls table."""
        ...


class ActionRepo(Protocol):
    """Phase 9 (table `pending_actions`, migration 0004). Declared now so the UnitOfWork shape is final."""

    async def insert(self, rec: ActionRecord) -> None: ...
    async def get(self, action_id: UUID, *, for_update: bool = False) -> ActionRecord | None: ...
    async def update(self, rec: ActionRecord) -> None: ...


class OutboxRepo(Protocol):
    async def add(self, rec: OutboxRecord) -> None: ...
    async def enqueue(self, event: OutboxEvent) -> None:
        """Encode a connector.* event and add it in the caller's transaction."""
        ...

    async def fetch_unpublished(self, limit: int) -> list[OutboxRow]: ...
    async def mark_published(self, ids: Sequence[int], at: datetime) -> None: ...


class InboxRepo(Protocol):
    async def claim(self, consumer: str, event_id: str) -> bool:
        """True the first time (the event should be handled), False for a replay."""
        ...


class IdempotencyRepo(Protocol):
    async def begin(
        self,
        scope: str,
        key: str,
        request_hash: str,
        now: datetime,
        lock_seconds: int,
        ttl_seconds: int = 86400,
    ) -> IdemBegin:
        """A stored row older than `ttl_seconds` counts as a new request."""
        ...

    async def complete(
        self, scope: str, key: str, status_code: int, response: Mapping[str, Any]
    ) -> None: ...
    async def release(self, scope: str, key: str, *, force: bool = False) -> None:
        """Forget an attempt. Without `force` only an unfinished one (no stored response) is removed."""
        ...

    async def delete_older_than(self, cutoff: datetime) -> int: ...


class JobRepo(Protocol):
    async def enqueue(
        self,
        kind: str,
        payload: Mapping[str, Any],
        run_at: datetime,
        *,
        dedupe_key: str | None = None,
        payload_sealed: Sealed | None = None,
        max_attempts: int = 10,
    ) -> bool:
        """False when a job with the same dedupe_key already exists."""
        ...

    async def claim(
        self, limit: int, now: datetime, lock_seconds: int, kinds: Sequence[str] | None = None
    ) -> list[JobRecord]:
        """FOR UPDATE SKIP LOCKED: two workers never get the same job."""
        ...

    async def complete(self, job_id: int) -> None: ...
    async def retry_or_die(self, job_id: int, error: str, retry_at: datetime) -> None: ...
    async def clear_payload(self, job_id: int) -> None: ...


class UnitOfWork(Protocol):
    """An async context manager: one transaction, rolled back unless `commit()` was called.

    Lock order wherever more than one row is locked: connections, then credentials, then pending_actions.
    """

    @property
    def connections(self) -> ConnectionRepo: ...
    @property
    def credentials(self) -> CredentialRepo: ...
    @property
    def oauth_clients(self) -> OAuthClientRepo: ...
    @property
    def conn_events(self) -> ConnectionEventRepo: ...
    @property
    def actions(self) -> ActionRepo: ...
    @property
    def tool_calls(self) -> ToolCallRepo: ...
    @property
    def outbox(self) -> OutboxRepo: ...
    @property
    def inbox(self) -> InboxRepo: ...
    @property
    def idempotency(self) -> IdempotencyRepo: ...
    @property
    def jobs(self) -> JobRepo: ...

    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
    async def commit(self) -> None: ...


# --- Valkey-backed ports ---


class OAuthStateStore(Protocol):
    async def put(self, digest: str, payload: OAuthStatePayload, ttl_s: int) -> None:
        """Raises AppUnavailable when Valkey is down (OAuth state fails closed)."""
        ...

    async def take(self, digest: str) -> OAuthStatePayload | None:
        """GETDEL: single use."""
        ...


class ToolCache(Protocol):
    async def get_user_tools(self, user_id: UUID) -> list[ExposedTool] | None: ...
    async def generation(self, user_id: UUID) -> int:
        """The user's current tool-list generation (0 when none). Read it BEFORE computing a list."""
        ...

    async def set_user_tools(
        self, user_id: UUID, tools: list[ExposedTool], ttl_s: int, *, generation: int | None = None
    ) -> None:
        """Store under `generation` (as read before computing), so a bump in between makes the entry unreachable."""
        ...

    async def get_remote_tools(
        self, conn_id: UUID, catalog_version: str
    ) -> list[RemoteTool] | None: ...
    async def set_remote_tools(
        self, conn_id: UUID, catalog_version: str, tools: list[RemoteTool]
    ) -> None: ...
    async def bump_user_generation(self, user_id: UUID) -> None: ...


class DistributedLock(Protocol):
    def hold(self, key: str, ttl_ms: int, wait_ms: int) -> AbstractAsyncContextManager[bool]:
        """Yields True when the lock is held, False when it was not obtained within `wait_ms`."""
        ...


class RateLimiter(Protocol):
    async def take(self, bucket: str, key: str) -> RateDecision: ...


class ConcurrencyLimiter(Protocol):
    def slot(self, key: str, limit: int, ttl_ms: int) -> AbstractAsyncContextManager[bool]: ...


# --- other services ---


class EntitlementsPort(Protocol):
    async def limits_for(self, user_id: UUID) -> PlanLimits:
        """Raises BillingUnavailable."""
        ...


class LimitsCache(Protocol):
    async def get(self, user_id: UUID) -> PlanLimits | None:
        """Limits cached for 60 s."""
        ...

    async def get_last(self, user_id: UUID) -> PlanLimits | None:
        """The last known limits, kept 24 h for billing outages."""
        ...

    async def put(self, user_id: UUID, limits: PlanLimits) -> None: ...


class OAuthMetaCache(Protocol):
    async def get(self, app_id: str) -> AuthServerMeta | None: ...
    async def put(self, app_id: str, meta: AuthServerMeta) -> None:
        """Cached for an hour (discovery result)."""
        ...


class OAuthDiscovery(Protocol):
    async def discover(self, app: AppSpec) -> AuthServerMeta: ...


class OAuthClientResolver(Protocol):
    def is_configured(self, app: AppSpec) -> bool:
        """False when no client is available (the app is reported enabled: false)."""
        ...

    async def client_for(self, app: AppSpec) -> OAuthClient:
        """The client to start a new sign-in with: static from settings, or the app's current registered client."""
        ...

    async def client_by_id(self, app: AppSpec, client_id: str | None) -> OAuthClient | None:
        """The client a grant was issued to (a refresh must use it). None when it is gone or marked broken.
        `client_id=None` means the current client."""
        ...


class TokenEndpoint(Protocol):
    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet: ...
    async def refresh(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, refresh_token: str
    ) -> TokenSet: ...
    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None: ...


class AccountInfo(Protocol):
    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel: ...


class ConnectorAdapter(Protocol):
    """One per AdapterKind."""

    async def list_tools(self, app: AppSpec, token: TokenSet) -> list[RemoteTool]: ...
    async def call_tool(
        self,
        app: AppSpec,
        token: TokenSet,
        name: str,
        args: Mapping[str, Any],
        timeout_s: float,
    ) -> RemoteResult: ...


class AppGuard(Protocol):
    """Per-app resilience around a call to an app: a bulkhead (calls in flight) and a circuit breaker."""

    async def run[T](self, app_id: str, fn: Callable[[], Awaitable[T]]) -> T: ...


class AuditSink(Protocol):
    def record(self, row: ToolCallRecord) -> None:
        """Non-blocking."""
        ...


class Metrics(Protocol):
    """A thin wrapper so app/ stays free of prometheus_client."""

    def tool_call(self, app: str, tool: str, status: str, seconds: float) -> None: ...
    def oauth(self, app: str, result: str) -> None: ...
    def refresh(self, app: str, result: str) -> None: ...
    def client_broken(self, app: str) -> None: ...
    def tools_list(self, cache: str, seconds: float) -> None: ...
