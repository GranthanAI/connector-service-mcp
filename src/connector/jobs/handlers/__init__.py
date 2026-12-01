"""Job handlers, one per job kind, registered by the `job_handler` decorator.

A handler runs inside the unit of work that then marks the job done, so its database changes and the job's
completion commit together. It raises to ask for a retry (backoff in jobs/runner.py).
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from connector.app.ports import (
    Clock,
    OAuthClientResolver,
    OAuthDiscovery,
    SecretCipher,
    TokenEndpoint,
    UnitOfWork,
)
from connector.app.records import JobRecord
from connector.app.token_service import TokenService
from connector.domain.catalog import Catalog


@dataclass(frozen=True)
class JobDeps:
    """What handlers need beyond the unit of work: the catalogue and the OAuth ports."""

    catalog: Catalog
    clients: OAuthClientResolver
    discovery: OAuthDiscovery
    token_endpoint: TokenEndpoint
    token_service: TokenService | None = None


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
MAX_ATTEMPTS: dict[str, int] = {"revoke": 6, "heartbeat": 3, "proactive_refresh": 1}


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
    from connector.jobs.handlers import proactive_refresh, revoke  # noqa: F401

    return HANDLERS
