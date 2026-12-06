"""Plan limits (LLD 4.6). billing-service decides the numbers; this service enforces them."""

from collections.abc import Sequence
from dataclasses import dataclass

from connector.connections.domain import Connection

UNLIMITED = -1


@dataclass(frozen=True)
class PlanLimits:
    connectors: int  # -1 unlimited
    connector_writes_per_day: int  # 0 = not in plan, -1 unlimited


def can_connect(limits: PlanLimits, live_count: int) -> bool:
    """May a user with `live_count` live connections add another?"""
    if limits.connectors == UNLIMITED:
        return True
    return live_count < limits.connectors


def can_write(limits: PlanLimits) -> bool:
    """Writes need a non-zero daily limit."""
    return limits.connector_writes_per_day != 0


def pick_usable_connections(limits: PlanLimits, conns: Sequence[Connection]) -> list[Connection]:
    """The oldest `limits.connectors` live connections are usable; the rest are over the limit after a downgrade.
    Ordered by created_at, then id, so the result is deterministic."""
    live = sorted((c for c in conns if c.is_live), key=lambda c: (c.created_at, c.id.int))
    if limits.connectors == UNLIMITED:
        return live
    return live[: max(limits.connectors, 0)]
