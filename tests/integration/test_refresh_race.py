"""Token refresh under concurrency, with an app that ROTATES refresh tokens (reusing an old one revokes the grant)."""

import asyncio
from uuid import uuid4

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.errors import AppUnavailable
from tests.support import infra
from tests.support.notion_env import notion_env


class FailingCommits:
    """Wraps a unit-of-work factory: while armed, a transaction that wrote credentials fails to commit."""

    def __init__(self, factory):  # type: ignore[no-untyped-def]
        self._factory = factory
        self.armed = False
        self.failures = 0

    def __call__(self):  # type: ignore[no-untyped-def]
        owner = self

        class Uow:
            def __init__(self) -> None:
                self._real = owner._factory()
                self.wrote_credentials = False

            async def __aenter__(self):  # type: ignore[no-untyped-def]
                await self._real.__aenter__()
                return self

            async def __aexit__(self, *exc):  # type: ignore[no-untyped-def]
                return await self._real.__aexit__(*exc)

            async def commit(self) -> None:
                if owner.armed and self.wrote_credentials:
                    owner.failures += 1
                    raise RuntimeError("the database went away")
                await self._real.commit()

            @property
            def credentials(self):  # type: ignore[no-untyped-def]
                real, outer = self._real.credentials, self

                class Proxy:
                    def __getattr__(self, name: str):  # type: ignore[no-untyped-def]
                        return getattr(real, name)

                    async def upsert(self, rec):  # type: ignore[no-untyped-def]
                        outer.wrote_credentials = True
                        await real.upsert(rec)

                return Proxy()

            def __getattr__(self, name: str):  # type: ignore[no-untyped-def]
                return getattr(self._real, name)

        return Uow()


async def test_twenty_concurrent_callers_make_one_refresh_and_everyone_gets_the_new_token(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        old_access, old_refresh = await env.tokens(conn)
        env.clock.advance(hours=9)  # the access token (8 h) has expired
        record = await env.record(conn)

        results = await asyncio.gather(
            *(env.container.token_service.get_fresh_token(record) for _ in range(20))
        )

        assert len(env.server.refresh_requests) == 1  # one refresh call, not twenty
        assert env.server.refresh_requests[0]["refresh_token"] == old_refresh
        assert len({t.access_token for t in results}) == 1 and results[0].access_token != old_access
        new_access, new_refresh = await env.tokens(conn)
        assert results[0].access_token == new_access and new_refresh != old_refresh
        (grant,) = env.server.grants.values()
        assert (
            grant["current"] == new_refresh
            and grant["previous"] == old_refresh
            and not grant["revoked"]
        )
        assert (await env.record(conn)).status.value == "active"  # nobody was signed out
        assert ("notion", "ok") in env.metrics.refresh_events

        # and it keeps working: another expiry, another single refresh with the rotated token
        env.clock.advance(hours=9)
        stale = await env.record(conn)
        again = await asyncio.gather(
            *(env.container.token_service.get_fresh_token(stale) for _ in range(5))
        )
        assert len(env.server.refresh_requests) == 2 and len({t.access_token for t in again}) == 1
        assert env.server.refresh_requests[1]["refresh_token"] == new_refresh
        assert not next(iter(env.server.grants.values()))["revoked"]


async def test_a_token_that_is_still_valid_is_returned_without_calling_the_app(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await env.connect(uuid4())
        record = await env.record(conn)
        access, _ = await env.tokens(conn)
        tokens = await env.container.token_service.get_fresh_token(record)
        assert tokens.access_token == access and env.server.refresh_requests == []
        env.clock.advance(hours=7, minutes=59)  # within the 2 minute skew of the 8 h expiry
        assert (await env.container.token_service.get_fresh_token(record)).access_token != access
        assert len(env.server.refresh_requests) == 1


async def test_a_forced_refresh_that_loses_the_race_uses_the_winners_tokens(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await env.connect(uuid4())
        record = await env.record(conn)
        results = await asyncio.gather(
            *(env.container.token_service.get_fresh_token(record, force=True) for _ in range(10))
        )
        assert (
            len(env.server.refresh_requests) == 1
        )  # a forced refresh still happens only once for concurrent callers
        assert len({t.access_token for t in results}) == 1


async def test_a_failed_commit_after_a_successful_refresh_recovers_with_the_previous_token(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        old_access, old_refresh = await env.tokens(conn)
        env.clock.advance(hours=9)
        flaky = FailingCommits(env.container.uow_factory)
        env.container.token_service._uow_factory = flaky  # type: ignore[assignment]
        flaky.armed = True
        record = await env.record(conn)

        with structlog.testing.capture_logs() as logs:
            try:
                await env.container.token_service.get_fresh_token(record)
                raise AssertionError("the call must fail")
            except AppUnavailable:
                pass
        assert flaky.failures == 2  # tried, retried once, gave up
        critical = [e for e in logs if e["event"] == "refresh_commit_failed"]
        assert len(critical) == 1 and critical[0]["log_level"] == "critical"
        assert critical[0]["connection_id"] == str(conn) and old_refresh not in str(logs)
        # the app already rotated, but we still hold the previous token
        assert await env.tokens(conn) == (old_access, old_refresh)
        (grant,) = env.server.grants.values()
        assert grant["previous"] == old_refresh and grant["current"] != old_refresh

        flaky.armed = False  # the database is back
        recovered = await env.container.token_service.get_fresh_token(await env.record(conn))
        assert recovered.access_token != old_access
        assert (
            env.server.refresh_requests[1]["refresh_token"] == old_refresh
        )  # the grace token the app still honours
        assert not grant["revoked"] and (await env.record(conn)).status.value == "active"
        assert (await env.tokens(conn))[0] == recovered.access_token


async def test_the_lock_is_released_so_a_later_refresh_is_not_blocked(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        conn = await env.connect(uuid4())
        env.clock.advance(hours=9)
        record = await env.record(conn)
        await env.container.token_service.get_fresh_token(record)
        async with env.container.lock.hold(
            env.container.token_service._lock_key(conn), 1000, 0
        ) as got:
            assert got is True  # nothing is left holding the refresh lock


async def test_uow_factory_wrapper_is_transparent(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    flaky = FailingCommits(lambda: SqlUnitOfWork(app_engine))
    async with flaky() as uow:
        assert await uow.connections.list_for_user(uuid4(), live_only=True) == []
