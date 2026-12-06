"""PlanGate with fakes only: every fallback rule, with no network."""

from uuid import uuid4

import pytest

from connector.platform.errors import AppUnavailable
from connector.platform.limits import PlanLimits
from connector.platform.plan_gate import UNKNOWN_LIMITS, PlanGate
from tests.fakes.ports import FakeEntitlements, FakeLimitsCache


def gate(
    limits: PlanLimits | None = None,
) -> tuple[PlanGate, FakeEntitlements, FakeLimitsCache]:
    ent, cache = FakeEntitlements(limits or PlanLimits(5, 20)), FakeLimitsCache()
    return PlanGate(ent, cache), ent, cache


async def test_billing_is_asked_once_then_the_cache_answers() -> None:
    g, ent, _ = gate()
    user = uuid4()
    assert [await g.for_connect(user), await g.for_listing(user), await g.for_calls(user)] == [
        PlanLimits(5, 20)
    ] * 3
    assert ent.calls == 1


async def test_an_expired_cache_entry_asks_billing_again_and_picks_up_a_plan_change() -> None:
    g, ent, cache = gate(PlanLimits(1, 0))
    user = uuid4()
    assert await g.for_connect(user) == PlanLimits(1, 0)
    ent.limits = PlanLimits(10, 100)  # the user upgraded
    cache.expire_fresh()
    assert await g.for_connect(user) == PlanLimits(10, 100) and ent.calls == 2


async def test_billing_down_uses_the_last_known_value_for_every_mode() -> None:
    g, ent, cache = gate()
    user = uuid4()
    await g.for_connect(user)
    cache.expire_fresh()
    ent.down = True
    for call in (g.for_connect, g.for_listing, g.for_calls):
        assert await call(user) == PlanLimits(5, 20)


async def test_billing_down_and_nothing_known() -> None:
    g, ent, _ = gate()
    ent.down = True
    user = uuid4()
    with pytest.raises(AppUnavailable):
        await g.for_connect(user)
    assert await g.for_listing(user) == UNKNOWN_LIMITS == PlanLimits(-1, 0)
    assert await g.for_calls(user) == PlanLimits(-1, 0)


async def test_users_do_not_share_limits() -> None:
    g, ent, _ = gate()
    a, b = uuid4(), uuid4()
    await g.for_connect(a)
    ent.down = True
    with pytest.raises(AppUnavailable):
        await g.for_connect(b)  # nothing known for b, whatever is known for a
