"""The in-memory fakes must behave like the real adapters, so later unit tests can trust them. Each scenario below
mirrors an assertion from the integration tests (test_repos.py, test_valkey_primitives.py)."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from connector.connections.domain import ConnStatus
from connector.platform import aad
from connector.platform.errors import AlreadyConnected, DecryptError
from connector.platform.records import (
    ConnectionRecord,
    CredentialRecord,
    ExposedTool,
    IdemInProgress,
    IdemMismatch,
    IdemNew,
    IdemReplay,
    JobStatus,
    OAuthStatePayload,
    OutboxRecord,
    Sealed,
)
from tests.fakes.ports import (
    FakeCipher,
    FakeConcurrencyLimiter,
    FakeLock,
    FakeOAuthStateStore,
    FakeRateLimiter,
    FakeState,
    FakeToolCache,
    FakeUnitOfWork,
)
from tests.support.clock import FrozenClock

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def rec(user: UUID, app: str = "github", **over: object) -> ConnectionRecord:
    base: dict[str, object] = {
        "id": uuid4(), "user_id": user, "app_id": app, "status": ConnStatus.ACTIVE,
        "catalog_version": "v1", "created_at": NOW,
    }  # fmt: skip
    return ConnectionRecord(**{**base, **over})  # type: ignore[arg-type]


async def test_insert_get_duplicate_revoke_insert_again() -> None:
    store = FakeState()
    user = uuid4()
    a = rec(user)
    async with FakeUnitOfWork(store) as uow:
        await uow.connections.insert(a)
        assert await uow.connections.get(a.id) == a
        assert await uow.connections.get_live(user, "github") == a
        with pytest.raises(AlreadyConnected):
            await uow.connections.insert(rec(user))
        await uow.connections.insert(rec(user, "notion"))  # another app is fine
        await uow.connections.update_status(a.id, ConnStatus.REVOKED, NOW)
        assert await uow.connections.get_live(user, "github") is None
        b = rec(user)
        await uow.connections.insert(b)  # a revoked row does not block a new live one
        assert [c.id for c in await uow.connections.list_for_user(user, live_only=True)] == sorted(
            [b.id, (await uow.connections.get_live(user, "notion")).id],  # type: ignore[union-attr]
            key=lambda i: (NOW, i),
        )
        assert len(await uow.connections.list_for_user(user, live_only=False)) == 3
        await uow.commit()


async def test_status_changes_keep_the_timestamp_invariants() -> None:
    store = FakeState()
    c = rec(uuid4())
    async with FakeUnitOfWork(store) as uow:
        await uow.connections.insert(c)
        await uow.connections.update_status(c.id, ConnStatus.NEEDS_REAUTH, NOW)
        got = await uow.connections.get(c.id)
        assert got is not None and got.needs_reauth_since == NOW and got.revoked_at is None
        await uow.connections.update_status(c.id, ConnStatus.ACTIVE, NOW)
        got = await uow.connections.get(c.id)
        assert got is not None and got.needs_reauth_since is None
        await uow.connections.update_status(c.id, ConnStatus.REVOKED, NOW)
        got = await uow.connections.get(c.id)
        assert got is not None and got.revoked_at == NOW and got.needs_reauth_since is None


async def test_unit_of_work_keeps_changes_only_on_commit() -> None:
    store = FakeState()
    c = rec(uuid4())
    async with FakeUnitOfWork(store) as uow:
        await uow.connections.insert(c)  # no commit
    async with FakeUnitOfWork(store) as uow:
        assert await uow.connections.get(c.id) is None
        await uow.connections.insert(c)
        await uow.commit()
    async with FakeUnitOfWork(store) as uow:
        assert await uow.connections.get(c.id) == c


async def test_credentials_iterate_by_key_in_pages() -> None:
    store = FakeState()
    async with FakeUnitOfWork(store) as uow:
        ids = [uuid4() for _ in range(5)]
        for i in ids:
            await uow.credentials.upsert(
                CredentialRecord(i, Sealed("k1", b"a" * 20), None, None, NOW)
            )
        await uow.credentials.upsert(
            CredentialRecord(uuid4(), Sealed("k2", b"b" * 20), None, None, NOW)
        )
        pages = [p async for p in uow.credentials.iter_by_key("k1", 2)]
        assert [len(p) for p in pages] == [2, 2, 1]
        assert sorted(c.connection_id for p in pages for c in p) == sorted(ids)
        await uow.credentials.delete(ids[0])
        assert await uow.credentials.get(ids[0]) is None


async def test_outbox_inbox_idempotency_and_jobs() -> None:
    store = FakeState()
    async with FakeUnitOfWork(store) as uow:
        await uow.outbox.add(OutboxRecord("t", "u", "e", b"1"))
        await uow.outbox.add(OutboxRecord("t", "u", "e", b"2"))
        rows = await uow.outbox.fetch_unpublished(10)
        await uow.outbox.mark_published([rows[0].id], NOW)
        assert [r.record.payload for r in await uow.outbox.fetch_unpublished(10)] == [b"2"]

        assert await uow.inbox.claim("c", "e1") is True
        assert await uow.inbox.claim("c", "e1") is False

        assert isinstance(await uow.idempotency.begin("s", "k", "h", NOW, 30), IdemNew)
        assert isinstance(
            await uow.idempotency.begin("s", "k", "h", NOW + timedelta(seconds=5), 30),
            IdemInProgress,
        )
        assert isinstance(await uow.idempotency.begin("s", "k", "x", NOW, 30), IdemMismatch)
        await uow.idempotency.complete("s", "k", 201, {"id": 1})
        assert await uow.idempotency.begin("s", "k", "h", NOW, 30) == IdemReplay(201, {"id": 1})

        assert await uow.jobs.enqueue("revoke", {}, NOW, dedupe_key="d1", max_attempts=2)
        assert not await uow.jobs.enqueue("revoke", {}, NOW, dedupe_key="d1")
        job = (await uow.jobs.claim(5, NOW, 60))[0]
        assert job.status is JobStatus.RUNNING and job.attempts == 1
        assert await uow.jobs.claim(5, NOW + timedelta(seconds=10), 60) == []
        await uow.jobs.retry_or_die(job.id, "x", NOW + timedelta(minutes=1))
        job = (await uow.jobs.claim(5, NOW + timedelta(minutes=2), 60))[0]
        assert job.attempts == 2
        await uow.jobs.retry_or_die(job.id, "x", NOW + timedelta(minutes=3))
        assert await uow.jobs.claim(5, NOW + timedelta(days=1), 60) == []  # dead after max attempts


async def test_oauth_state_is_single_use_and_expires() -> None:
    clock = FrozenClock(NOW)
    store = FakeOAuthStateStore(clock)
    payload = OAuthStatePayload(uuid4(), "github", "v", None, None, NOW)
    await store.put("d", payload, 600)
    assert await store.take("d") == payload
    assert await store.take("d") is None
    await store.put("d2", payload, 600)
    clock.advance(minutes=11)
    assert await store.take("d2") is None


async def test_tool_cache_generations() -> None:
    cache = FakeToolCache()
    user = uuid4()
    tool = ExposedTool("github__x", "github", "d", {})
    assert await cache.get_user_tools(user) is None
    gen = await cache.generation(user)
    await cache.set_user_tools(user, [tool], 300, generation=gen)
    assert await cache.get_user_tools(user) == [tool]
    await cache.bump_user_generation(user)
    assert await cache.get_user_tools(user) is None
    await cache.set_user_tools(user, [tool], 300, generation=gen)  # computed before the bump
    assert await cache.get_user_tools(user) is None


async def test_lock_rate_limiter_and_semaphore() -> None:
    lock = FakeLock()
    async with lock.hold("k", 1000, 0) as first:
        assert first
        async with lock.hold("k", 1000, 30) as second:
            assert second is False
    async with lock.hold("k", 1000, 0) as again:
        assert again

    limiter = FakeRateLimiter({"b": 2})
    assert [(await limiter.take("b", "u")).allowed for _ in range(3)] == [True, True, False]
    assert (await limiter.take("b", "other")).allowed

    sem = FakeConcurrencyLimiter()
    async with sem.slot("k", 1, 1000) as a, sem.slot("k", 1, 1000) as b:
        assert (a, b) == (True, False)
    async with sem.slot("k", 1, 1000) as c:
        assert c


async def test_concurrent_lock_holders_never_overlap() -> None:
    lock = FakeLock()
    inside = peak = 0

    async def worker() -> None:
        nonlocal inside, peak
        async with lock.hold("k", 1000, 2000) as got:
            assert got
            inside += 1
            peak = max(peak, inside)
            await asyncio.sleep(0.01)
            inside -= 1

    await asyncio.gather(*(worker() for _ in range(5)))
    assert peak == 1


def test_fake_cipher_fails_like_the_real_one() -> None:
    c = FakeCipher()
    conn, user = uuid4(), uuid4()
    sealed = c.encrypt(b"tok", aad.aad_credentials(conn, user, "access"))
    assert c.decrypt(sealed, aad.aad_credentials(conn, user, "access")) == b"tok"
    with pytest.raises(DecryptError):
        c.decrypt(sealed, aad.aad_credentials(conn, user, "refresh"))
    with pytest.raises(DecryptError):
        c.decrypt(Sealed("other", sealed.blob), aad.aad_credentials(conn, user, "access"))
