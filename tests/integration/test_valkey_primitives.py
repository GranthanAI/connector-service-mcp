"""Locks, limiters, OAuth state and the tool cache on the shared graphgpt-redis (db 15, throwaway namespace)."""

import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from connector.platform.errors import AppUnavailable
from connector.platform.records import ExposedTool, OAuthStatePayload, RemoteTool
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.locks import ValkeyLock
from connector.platform.valkey.oauth_state import ValkeyOAuthStateStore
from connector.platform.valkey.rate_limit import Bucket, ValkeyConcurrencyLimiter, ValkeyRateLimiter
from connector.platform.valkey.tool_cache import ValkeyToolCache
from tests.support import infra


@pytest.fixture
async def client(valkey_box: infra.ValkeySandbox):  # type: ignore[no-untyped-def]
    c = make_client(valkey_box.url)
    yield c
    await c.aclose()


@pytest.fixture
def keys(valkey_box: infra.ValkeySandbox) -> KeyBuilder:
    return KeyBuilder(valkey_box.namespace)


@pytest.fixture
async def dead_client():  # type: ignore[no-untyped-def]
    c = make_client("redis://127.0.0.1:1/15", socket_timeout=0.3)  # nothing listens on port 1
    yield c
    await c.aclose()


class Clock:
    def __init__(self) -> None:
        self.ms = 1_000_000

    def __call__(self) -> int:
        return self.ms


def test_keys_carry_the_namespace_and_follow_lld_9(keys: KeyBuilder) -> None:
    ns, u = keys.namespace, uuid4()
    assert keys.oauth_state("abc") == f"{ns}oauth:state:abc"
    assert keys.user_tools(u, 3) == f"{ns}tools:user:{u}:3"
    assert keys.refresh_lock(u) == f"{ns}lock:refresh:{u}"
    assert keys.rate("tool_calls_user", str(u)) == f"{ns}rl:tool_calls_user:{u}"
    assert keys.writes_today(u, datetime(2026, 12, 1).date()) == f"{ns}writes:{u}:20261201"
    assert KeyBuilder().oauth_meta("notion") == "conn:oauth:meta:notion"


async def test_lock_has_one_holder_and_token_checked_release(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    lock = ValkeyLock(client)
    key = keys.refresh_lock(uuid4())
    async with lock.hold(key, ttl_ms=5000, wait_ms=0) as first:
        assert first is True
        async with lock.hold(key, ttl_ms=5000, wait_ms=100) as second:
            assert second is False  # waited 100 ms, still held
        assert await client.exists(key) == 1  # the failed holder did not release it
        await client.set(
            key, "someone-elses-token", px=5000
        )  # the lock was lost and taken by another owner
    assert await client.get(key) == "someone-elses-token"  # our release did not delete their lock
    assert await client.exists(key) == 1


async def test_lock_is_released_and_can_be_retaken(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    lock = ValkeyLock(client)
    key = keys.dcr_lock("notion")
    async with lock.hold(key, 5000, 0) as a:
        assert a
    assert await client.exists(key) == 0
    async with lock.hold(key, 5000, 0) as b:
        assert b


async def test_lock_expires_and_a_waiter_gets_it(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    lock = ValkeyLock(client)
    key = keys.refresh_lock(uuid4())
    async with lock.hold(key, ttl_ms=150, wait_ms=0) as first:
        assert first
        async with lock.hold(key, ttl_ms=5000, wait_ms=2000) as waiter:
            assert waiter is True  # got it after the first holder's TTL ran out


async def test_only_one_of_many_concurrent_holders(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    lock = ValkeyLock(client)
    key = keys.refresh_lock(uuid4())
    inside = 0
    peak = 0

    async def worker() -> bool:
        nonlocal inside, peak
        async with lock.hold(key, 5000, 3000) as got:
            if got:
                inside += 1
                peak = max(peak, inside)
                await asyncio.sleep(0.02)
                inside -= 1
            return got

    results = await asyncio.gather(*(worker() for _ in range(8)))
    assert peak == 1 and all(results)


async def test_token_bucket_allows_n_then_refuses_with_retry_after(
    client, keys: KeyBuilder
) -> None:  # type: ignore[no-untyped-def]
    clock = Clock()
    limiter = ValkeyRateLimiter(
        client, keys, {"b": Bucket(rate_per_second=2, burst=5)}, now_ms=clock
    )
    user = str(uuid4())
    assert [(await limiter.take("b", user)).allowed for _ in range(5)] == [True] * 5
    refused = await limiter.take("b", user)
    assert refused.allowed is False and refused.retry_after_s == pytest.approx(
        0.5, abs=0.01
    )  # 2 per second
    assert (await limiter.take("b", str(uuid4()))).allowed  # another key has its own bucket
    clock.ms += 500  # one token is back
    assert (await limiter.take("b", user)).allowed
    assert not (await limiter.take("b", user)).allowed
    clock.ms += 60_000  # refill is capped at the burst
    assert [(await limiter.take("b", user)).allowed for _ in range(6)] == [True] * 5 + [False]
    assert 0 < await client.pttl(keys.rate("b", user)) <= 10_000


async def test_semaphore_limit_and_dead_holder_slot_expires(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    clock = Clock()
    sem = ValkeyConcurrencyLimiter(client, now_ms=clock)
    key = keys.user_calls(uuid4())
    async with (
        sem.slot(key, 3, 20_000) as a,
        sem.slot(key, 3, 20_000) as b,
        sem.slot(key, 3, 20_000) as c,
        sem.slot(key, 3, 20_000) as d,
    ):
        assert [a, b, c, d] == [True, True, True, False]
    async with sem.slot(key, 3, 20_000) as again:  # released slots are free again
        assert again

    # a holder that dies never releases: its slot expires on its own
    for _ in range(3):
        cm = sem.slot(key, 3, 5_000)
        assert await cm.__aenter__() is True  # never exited
    async with sem.slot(key, 3, 5_000) as full:
        assert full is False
    clock.ms += 5_001
    async with sem.slot(key, 3, 5_000) as free:
        assert free is True


async def test_oauth_state_is_single_use_with_a_ttl(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    store = ValkeyOAuthStateStore(client, keys)
    payload = OAuthStatePayload(
        uuid4(), "github", "verifier-xyz", "/settings/connectors", None, datetime.now(UTC)
    )
    await store.put("digest1", payload, ttl_s=600)
    assert 0 < await client.ttl(keys.oauth_state("digest1")) <= 600
    assert await store.take("digest1") == payload
    assert await store.take("digest1") is None  # GETDEL: used once
    assert await store.take("never-stored") is None
    reconnect = OAuthStatePayload(uuid4(), "notion", "v2", None, uuid4(), datetime.now(UTC))
    await store.put("digest2", reconnect, 1)
    await asyncio.sleep(1.2)
    assert await store.take("digest2") is None  # expired
    await client.set(keys.oauth_state("junk"), "not json")
    assert await store.take("junk") is None


async def test_oauth_state_repr_hides_the_verifier() -> None:
    payload = OAuthStatePayload(uuid4(), "github", "verifier-xyz", None, None, datetime.now(UTC))
    assert "verifier-xyz" not in repr(payload) and "verifier-xyz" not in str(payload)


async def test_a_generation_bump_makes_the_old_list_unreachable(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    cache = ValkeyToolCache(client, keys)
    user = uuid4()
    tool = ExposedTool(
        "github__search_code",
        "github",
        "Search code",
        {"type": "object"},
        "when",
        "",
        "",
        True,
        "read",
    )
    assert await cache.get_user_tools(user) is None
    gen = await cache.generation(user)
    await cache.set_user_tools(user, [tool], 300, generation=gen)
    assert await cache.get_user_tools(user) == [tool]
    await cache.bump_user_generation(user)
    assert await cache.get_user_tools(user) is None
    assert await cache.generation(user) == gen + 1
    assert 0 < await client.ttl(keys.user_gen(user)) <= 7 * 24 * 3600
    assert (
        await client.exists(keys.user_tools(user, gen)) == 1
    )  # the old entry is only unreachable, it expires itself
    # a list computed before the bump but stored after it lands under the old generation
    await cache.set_user_tools(user, [tool], 300, generation=gen)
    assert await cache.get_user_tools(user) is None
    await cache.set_user_tools(user, [tool], 300)
    assert await cache.get_user_tools(user) == [tool]


async def test_remote_tool_cache_is_keyed_by_catalog_version(client, keys: KeyBuilder) -> None:  # type: ignore[no-untyped-def]
    cache = ValkeyToolCache(client, keys)
    conn = uuid4()
    tools = [
        RemoteTool("search", "Search", {"type": "object", "properties": {"q": {"type": "string"}}})
    ]
    await cache.set_remote_tools(conn, "v1", tools)
    assert await cache.get_remote_tools(conn, "v1") == tools
    assert await cache.get_remote_tools(conn, "v2") is None  # a new catalogue version rebuilds
    assert await client.ttl(keys.remote_tools(conn, "v1")) <= 900
    await client.set(keys.remote_tools(conn, "bad"), "{not json")
    assert await cache.get_remote_tools(conn, "bad") is None


async def test_with_valkey_down_limits_allow_and_state_and_locks_refuse(
    dead_client, keys: KeyBuilder
) -> None:  # type: ignore[no-untyped-def]
    limiter = ValkeyRateLimiter(dead_client, keys, {"b": Bucket(1, 1)})
    sem = ValkeyConcurrencyLimiter(dead_client)
    for _ in range(3):  # fails open every time, never refuses
        assert (await limiter.take("b", "u")).allowed
    async with sem.slot("k", 1, 1000) as a, sem.slot("k", 1, 1000) as b:
        assert a is True and b is True

    payload = OAuthStatePayload(uuid4(), "github", "v", None, None, datetime.now(UTC))
    store = ValkeyOAuthStateStore(dead_client, keys)
    with pytest.raises(AppUnavailable):
        await store.put("d", payload, 600)
    with pytest.raises(AppUnavailable):
        await store.take("d")

    with pytest.raises(AppUnavailable):  # a refresh without a lock is never attempted
        async with ValkeyLock(dead_client).hold("k", 1000, 100):
            raise AssertionError("must not get here")

    cache = ValkeyToolCache(dead_client, keys)
    user = uuid4()
    assert await cache.get_user_tools(user) is None
    assert await cache.get_remote_tools(uuid4(), "v1") is None
    await cache.set_user_tools(user, [], 300)  # skipped, no error
    await cache.set_remote_tools(uuid4(), "v1", [])
    await cache.bump_user_generation(user)
    assert await cache.generation(user) == 0


async def test_no_key_leaks_outside_the_sandbox_namespace(
    client, keys: KeyBuilder, valkey_box: infra.ValkeySandbox
) -> None:  # type: ignore[no-untyped-def]
    await client.set(keys.oauth_meta("x"), "1")
    await infra.clean_valkey(valkey_box)
    assert [k async for k in client.scan_iter(match=valkey_box.namespace + "*")] == []
