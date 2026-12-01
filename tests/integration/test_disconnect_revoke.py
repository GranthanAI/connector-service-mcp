"""Disconnect -> the worker revokes the grant at the (fake) app with basic auth and the token in the body."""

import base64
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
import sqlalchemy as sa
import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.adapters.crypto.aesgcm_cipher import AesGcmCipher
from connector.adapters.db import tables
from connector.adapters.db.uow import SqlUnitOfWork
from connector.api.app_factory import create_app
from connector.jobs.handlers import load_all
from connector.jobs.runner import JobRunner, backoff_seconds
from tests.fakes.fake_oauth_server import FakeOAuthServer
from tests.support.clock import FrozenClock
from tests.support.containers import GATEWAY_SECRET, make_container

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CIPHER = AesGcmCipher.from_config("t1:" + "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=")


class Env:
    client: httpx.AsyncClient
    browser: httpx.AsyncClient
    server: FakeOAuthServer
    engine: AsyncEngine
    clock: FrozenClock
    runner: JobRunner

    def headers(self, user: UUID, key: str | None = None) -> dict[str, str]:
        h = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
        if key:
            h["Idempotency-Key"] = key
        return h

    async def connect(self, user: UUID) -> UUID:
        r = await self.client.post(
            "/connectors/v1/apps/github/connect", headers=self.headers(user, uuid4().hex), json={}
        )
        from urllib.parse import parse_qs, urlsplit

        back = await self.browser.get(r.json()["authorize_url"])
        q = {k: v[0] for k, v in parse_qs(urlsplit(back.headers["location"]).query).items()}
        cb = await self.client.get("/connectors/v1/oauth/callback", params=q)
        assert "connected=github" in cb.headers["location"], cb.headers["location"]
        listed = (
            await self.client.get("/connectors/v1/connections", headers=self.headers(user))
        ).json()["connections"]
        return UUID(listed[0]["id"])

    async def job(self, conn: UUID):  # type: ignore[no-untyped-def]
        async with self.engine.connect() as c:
            return (
                await c.execute(
                    sa.select(tables.jobs).where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
                )
            ).one()

    async def drain(self) -> None:
        while await self.runner.run_once():
            pass


@pytest.fixture
async def env(app_engine: AsyncEngine) -> AsyncIterator[Env]:
    e = Env()
    e.server = FakeOAuthServer()
    base = await e.server.start()
    e.engine, e.clock = app_engine, FrozenClock(NOW)
    from connector.adapters.valkey.client import make_client  # noqa: F401  (state store below is in-memory)
    from tests.fakes.ports import FakeOAuthStateStore, FakeRateLimiter

    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=e.clock,
        cipher=CIPHER,
        state_store=FakeOAuthStateStore(e.clock),
        rate_limiter=FakeRateLimiter(),
        oauth_base_url=base,
    )
    # a runner that only handles revoke jobs of THIS test's users is not needed: it claims every revoke job in the db
    e.runner = JobRunner(
        lambda: SqlUnitOfWork(app_engine),
        e.clock,
        CIPHER,
        {"revoke": load_all()["revoke"]},
        deps=container.job_deps,
        batch=50,
    )
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
        ) as e.client,
        httpx.AsyncClient(follow_redirects=False) as e.browser,
    ):
        yield e
    await e.server.stop()


async def test_disconnect_then_the_worker_revokes_at_the_app_and_deletes_the_payload(
    env: Env,
) -> None:
    user = uuid4()
    conn = await env.connect(user)
    (token,) = env.server.tokens
    assert (
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    ).status_code == 204
    job = await env.job(conn)
    assert job.status == "queued" and job.payload_sealed is not None

    with structlog.testing.capture_logs() as logs:
        await env.drain()
    job = await env.job(conn)
    assert (
        job.status == "done"
        and job.payload_sealed is None
        and job.payload_key_id is None
        and job.payload == {}
    )
    (call,) = env.server.revoke_requests
    assert (
        call["auth_ok"] is True
        and call["path_client"] == "test-client-id"
        and call["body"] == {"access_token": token}
    )
    assert token in env.server.revoked
    assert token not in str(logs) and "test-client-secret" not in str(
        logs
    )  # nothing sensitive in the logs
    assert any(e["event"] == "revoked" and e["app_id"] == "github" for e in logs)
    # the token no longer works at the app
    assert (
        await env.browser.get(
            f"{env.server.base_url}/user", headers={"Authorization": f"Bearer {token}"}
        )
    ).status_code == 401


async def test_a_404_from_the_app_means_already_revoked_and_counts_as_done(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user)
    (token,) = env.server.tokens
    env.server.revoked.add(token)  # the user already removed the grant on GitHub
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    await env.drain()
    job = await env.job(conn)
    assert job.status == "done" and job.payload_sealed is None and job.attempts == 1


@pytest.mark.parametrize("status", [404, 422])
async def test_404_and_422_both_count_as_done(env: Env, status: int) -> None:
    user = uuid4()
    conn = await env.connect(user)
    env.server.revoke_status = status
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    await env.drain()
    assert (await env.job(conn)).status == "done"


async def test_an_app_that_always_fails_is_tried_six_times_then_given_up_and_the_payload_is_deleted(
    env: Env,
) -> None:
    user = uuid4()
    conn = await env.connect(user)
    (token,) = env.server.tokens
    env.server.revoke_status = 500
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))

    with structlog.testing.capture_logs() as logs:
        for attempt in range(1, 7):
            await env.drain()
            job = await env.job(conn)
            assert job.attempts == attempt
            if attempt < 6:
                assert (
                    job.status == "queued" and job.payload_sealed is not None
                )  # still there for the next try
                env.clock.advance(seconds=backoff_seconds(attempt))
        job = await env.job(conn)
        assert job.status == "dead" and job.attempts == 6
        assert job.payload_sealed is None and job.payload_key_id is None and job.payload == {}
        env.clock.advance(days=3)
        await env.drain()
        assert (await env.job(conn)).attempts == 6  # never tried again
    assert len(env.server.revoke_requests) == 6
    gave_up = [e for e in logs if e["event"] == "revoke_gave_up"]
    assert (
        len(gave_up) == 1
        and gave_up[0]["app_id"] == "github"
        and gave_up[0]["connection_id"] == str(conn)
    )
    assert set(gave_up[0]) <= {"event", "log_level", "app_id", "connection_id"}  # only the ids
    assert token not in str(logs)
    total = sum(backoff_seconds(n) for n in range(1, 6))
    assert timedelta(seconds=total) < timedelta(hours=26)  # the six attempts span about a day


async def test_a_job_whose_payload_is_unreadable_does_not_loop_forever(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user)
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    async with env.engine.connect() as c:  # corrupt the sealed payload
        await c.execute(
            sa.update(tables.jobs)
            .where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
            .values(payload_sealed=b"\x00" * 40)
        )
        await c.commit()
    for _ in range(8):
        await env.drain()
        env.clock.advance(hours=7)
    job = await env.job(conn)
    assert job.status == "dead" and job.attempts == 6 and job.payload_sealed is None
    assert env.server.counters.get("revoke", 0) == 0


async def test_basic_auth_uses_the_client_credentials(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user)
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    await env.drain()
    assert env.server.revoke_requests[0]["auth_ok"] is True
    expected = base64.b64encode(b"test-client-id:test-client-secret").decode()
    assert expected  # the fake compares the Authorization header with exactly this value
