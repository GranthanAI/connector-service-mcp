"""PlanGate (LLD 5.3): plan limits with a 60 s cache, a 24 h last-known value, and the fallback rules.

cache hit                         -> use it (no call to billing)
billing answers                   -> cache it, use it
billing down, last known (< 24 h) -> use the last known value
billing down, nothing known       -> for_connect: refuse (AppUnavailable)
                                     for_listing / for_calls: connectors=-1, writes=0
                                     (listing and calls on existing connections still work; writes are refused)
"""

from uuid import UUID

import structlog

from connector.platform.errors import AppUnavailable, BillingUnavailable
from connector.platform.limits import PlanLimits
from connector.platform.ports import EntitlementsPort, LimitsCache

log = structlog.get_logger("connector.plan_gate")
UNKNOWN_LIMITS = PlanLimits(connectors=-1, connector_writes_per_day=0)


class PlanGate:
    def __init__(self, entitlements: EntitlementsPort, cache: LimitsCache) -> None:
        self._entitlements = entitlements
        self._cache = cache

    async def _known(self, user_id: UUID) -> PlanLimits | None:
        """Fresh cache, else billing, else the last known value; None when billing is down and nothing is known."""
        if (cached := await self._cache.get(user_id)) is not None:
            return cached
        try:
            limits = await self._entitlements.limits_for(user_id)
        except BillingUnavailable:
            last = await self._cache.get_last(user_id)
            log.warning("plan_limits_fallback", have_last_known=last is not None)
            return last
        await self._cache.put(user_id, limits)
        return limits

    async def for_connect(self, user_id: UUID) -> PlanLimits:
        """Connecting needs real limits: with none known the connect is refused."""
        limits = await self._known(user_id)
        if limits is None:
            raise AppUnavailable("billing")
        return limits

    async def listing(self, user_id: UUID) -> tuple[PlanLimits, bool]:
        """(limits, known). known is False when billing is down and nothing is cached: the limits are then a stand-in
        and the UI should not show a count."""
        limits = await self._known(user_id)
        return (limits, True) if limits is not None else (UNKNOWN_LIMITS, False)

    async def for_listing(self, user_id: UUID) -> PlanLimits:
        return await self._known(user_id) or UNKNOWN_LIMITS

    async def for_calls(self, user_id: UUID) -> PlanLimits:
        return await self._known(user_id) or UNKNOWN_LIMITS
