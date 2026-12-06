"""Job handlers, one per job kind, registered by the `job_handler` decorator.

A handler runs inside the unit of work that then marks the job done, so its database changes and the job's
completion commit together. It raises to ask for a retry (backoff in jobs/runner.py).
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from connector.actions.use_cases import ExpireActions, StuckActions
from connector.connections.use_cases.purge import PurgeUser
from connector.connectors.domain import Catalog
from connector.oauth.use_cases.token_service import TokenService
from connector.platform.crypto.rekey import ReencryptOldKeys
from connector.platform.ports import (
    Clock,
    OAuthClientResolver,
    OAuthDiscovery,
    SecretCipher,
    TokenEndpoint,
    UnitOfWork,
)
from connector.platform.records import JobRecord


@dataclass(frozen=True)
class JobDeps:
    """What handlers need beyond the unit of work: the catalogue and the OAuth ports."""

    catalog: Catalog
    clients: OAuthClientResolver
    discovery: OAuthDiscovery
    token_endpoint: TokenEndpoint
    token_service: TokenService | None = None
    purge_user: PurgeUser | None = None
    rekey: ReencryptOldKeys | None = None
    expire_actions: ExpireActions | None = None
    stuck_actions: StuckActions | None = None
    audit_retention_months: int = 3


@dataclass(frozen=True)
class JobContext:
    job: JobRecord
    uow: UnitOfWork
    clock: Clock
    cipher: SecretCipher
    deps: JobDeps | None = None


Handler = Callable[[JobContext], Awaitable[None]]
HANDLERS: dict[str, Handler] = {}

# Retries per kind: (max_attempts). The first try is attempt 1.
MAX_ATTEMPTS: dict[str, int] = {
    "revoke": 6, "heartbeat": 3, "proactive_refresh": 1, "partitions": 3, "purge_sweep": 3,
    "rekey": 3, "idempotency_gc": 1, "table_counts": 1, "expire_actions": 1, "stuck_actions": 1,
}  # fmt: skip


def job_handler(kind: str) -> Callable[[Handler], Handler]:
    def register(fn: Handler) -> Handler:
        if kind in HANDLERS:
            raise ValueError(f"two handlers for job kind {kind!r}")
        HANDLERS[kind] = fn
        return fn

    return register


@job_handler("heartbeat")
async def heartbeat(ctx: JobContext) -> None:
    """A no-op job used by tests and as a liveness signal for the scheduler."""
    return None


def load_all() -> dict[str, Handler]:
    """Import every handler module so the decorators run; returns the registry."""
    from connector.jobs.handlers import housekeeping, proactive_refresh, revoke  # noqa: F401

    return HANDLERS
