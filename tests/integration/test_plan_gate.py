"""PlanGate over the real gRPC client, the real Valkey limits cache (throwaway namespace) and a fake billing server."""

from collections.abc import AsyncIterator
from uuid import uuid4

import grpc
import pytest
import structlog

from connector.platform.billing import grpc_client
from connector.platform.billing.grpc_client import BillingGrpcClient
from connector.platform.errors import AppUnavailable, BillingUnavailable
from connector.platform.limits import PlanLimits
from connector.platform.plan_gate import UNKNOWN_LIMITS, PlanGate
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.limits_cache import ValkeyLimitsCache
from tests.fakes.fake_billing_grpc import FakeBilling
from tests.support import infra

TOKEN = "dev-billing-token"


class Env:
    def __init__(
        self,
        billing: FakeBilling,
        client: BillingGrpcClient,
        cache: ValkeyLimitsCache,
        gate: PlanGate,
    ) -> None:
        self.billing, self.client, self.cache, self.gate = billing, client, cache, gate


@pytest.fixture
async def env(valkey_box: infra.ValkeySandbox) -> AsyncIterator[Env]:
    billing = FakeBilling(required_token=TOKEN)
    target = await billing.start()
    client = BillingGrpcClient(target, TOKEN, deadline_s=0.5)
    valkey = make_client(valkey_box.url)
    keys = KeyBuilder(valkey_box.namespace)
    cache = ValkeyLimitsCache(valkey, keys)
    grpc_client.reset_missing_key_warning()
    yield Env(billing, client, cache, PlanGate(client, cache))
    await client.close()
    await valkey.aclose()
    await billing.stop()


async def test_billing_limits_are_mapped_and_the_call_carries_the_token(env: Env) -> None:
    user = uuid4()
    env.billing.limits = {"connectors": 5, "connector_writes_per_day": 20}
    assert await env.gate.for_connect(user) == PlanLimits(5, 20)
    call = env.billing.calls[0]
    assert call.user_id == str(user) and call.authorization == f"Bearer {TOKEN}"


async def test_a_cache_hit_makes_no_call_to_billing(env: Env) -> None:
    user = uuid4()
    assert await env.gate.for_listing(user) == PlanLimits(5, 20)
    assert await env.gate.for_calls(user) == PlanLimits(5, 20)
    assert await env.gate.for_connect(user) == PlanLimits(5, 20)
    assert len(env.billing.calls) == 1
    other = uuid4()  # another user is a miss
    await env.gate.for_listing(other)
    assert len(env.billing.calls) == 2


async def test_one_unavailable_then_ok_is_retried(env: Env) -> None:
    env.billing.unavailable_first = 1
    assert await env.gate.for_connect(uuid4()) == PlanLimits(5, 20)
    assert len(env.billing.calls) == 2


async def test_two_unavailable_in_a_row_is_billing_unavailable(env: Env) -> None:
    env.billing.unavailable_first = 2
    with pytest.raises(BillingUnavailable):
        await env.client.limits_for(uuid4())
    assert len(env.billing.calls) == 2  # exactly one retry


async def test_billing_down_with_a_last_known_value_uses_it(env: Env) -> None:
    user = uuid4()
    await env.gate.for_connect(user)  # caches fresh and last-known
    await env.cache._client.delete(env.cache._keys.limits(user))  # the 60 s entry has expired
    env.billing.fail_code = grpc.StatusCode.UNAVAILABLE
    assert await env.gate.for_connect(user) == PlanLimits(5, 20)
    assert await env.gate.for_listing(user) == PlanLimits(5, 20)
    assert await env.gate.for_calls(user) == PlanLimits(5, 20)


async def test_billing_down_without_a_last_known_value(env: Env) -> None:
    env.billing.fail_code = grpc.StatusCode.UNAVAILABLE
    user = uuid4()
    with pytest.raises(AppUnavailable):  # connecting is refused
        await env.gate.for_connect(user)
    listing = await env.gate.for_listing(
        user
    )  # listing and calls on existing connections still work ...
    calls = await env.gate.for_calls(user)
    assert (
        listing == calls == UNKNOWN_LIMITS == PlanLimits(connectors=-1, connector_writes_per_day=0)
    )
    assert calls.connector_writes_per_day == 0  # ... but writes are refused


async def test_missing_keys_mean_free_with_one_warning_per_process(env: Env) -> None:
    env.billing.limits = {}
    with structlog.testing.capture_logs() as logs:
        assert await env.gate.for_connect(uuid4()) == PlanLimits(1, 0)
        assert await env.gate.for_connect(uuid4()) == PlanLimits(1, 0)
    warnings = [e for e in logs if e["event"] == "billing_limit_keys_missing"]
    assert len(warnings) == 1
    env.billing.limits = {"connectors": 3}  # one key missing: that one is Free's value
    assert await env.gate.for_connect(uuid4()) == PlanLimits(3, 0)


async def test_unlimited_values_pass_through(env: Env) -> None:
    env.billing.limits = {"connectors": -1, "connector_writes_per_day": -1}
    assert await env.gate.for_connect(uuid4()) == PlanLimits(-1, -1)


async def test_a_wrong_token_is_billing_unavailable_and_never_retried(env: Env) -> None:
    bad = BillingGrpcClient(f"127.0.0.1:{env.billing.port}", "wrong-token", deadline_s=0.5)
    try:
        before = len(env.billing.calls)
        with pytest.raises(BillingUnavailable):
            await bad.limits_for(uuid4())
        assert len(env.billing.calls) == before + 1  # UNAUTHENTICATED is not retried
    finally:
        await bad.close()


async def test_a_slow_billing_is_cut_at_the_deadline(env: Env) -> None:
    env.billing.latency_s = 2.0
    with pytest.raises(BillingUnavailable):
        await env.client.limits_for(uuid4())


async def test_the_cache_keys_and_ttls(env: Env) -> None:
    user = uuid4()
    await env.gate.for_connect(user)
    assert 0 < await env.cache._client.ttl(env.cache._keys.limits(user)) <= 60
    assert 3600 < await env.cache._client.ttl(env.cache._keys.limits_last(user)) <= 24 * 3600


async def test_a_dead_valkey_still_works_but_asks_billing_every_time(env: Env) -> None:
    dead = ValkeyLimitsCache(
        make_client("redis://127.0.0.1:1/15", socket_timeout=0.2), KeyBuilder()
    )
    gate = PlanGate(env.client, dead)
    user = uuid4()
    assert await gate.for_connect(user) == PlanLimits(5, 20)
    assert await gate.for_connect(user) == PlanLimits(5, 20)
    assert len(env.billing.calls) == 2
