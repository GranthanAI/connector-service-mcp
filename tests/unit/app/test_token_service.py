"""TokenService with fakes only: every branch of get_fresh_token."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
import structlog

from connector.connections.domain import ConnStatus
from connector.connectors.loader import load_catalog
from connector.oauth.use_cases.token_service import TokenService
from connector.platform.aad import aad_credentials
from connector.platform.errors import (
    AppRateLimited,
    AppUnavailable,
    CallTimeout,
    ClientRejected,
    NeedsReauth,
    RefreshRejected,
)
from connector.platform.records import ConnectionRecord, CredentialRecord
from connector.platform.uuid7 import SequentialIds
from tests.fakes.ports import (
    FakeCipher,
    FakeClients,
    FakeDiscovery,
    FakeLock,
    FakeMetrics,
    FakeState,
    FakeTokenEndpoint,
    FakeToolCache,
    make_uow_factory,
)
from tests.support.clock import FrozenClock
from tests.support.containers import ROOT

NOW = datetime(2026, 12, 1, 9, tzinfo=UTC)
CATALOG = load_catalog(ROOT / "connectors")


class DeniedLock:
    """A lock someone else holds. `during` runs while we wait (to simulate the holder finishing)."""

    def __init__(self, during=None) -> None:  # type: ignore[no-untyped-def]
        self.during = during

    @asynccontextmanager
    async def hold(self, key: str, ttl_ms: int, wait_ms: int):  # type: ignore[no-untyped-def]
        if self.during is not None:
            await self.during()
        yield False


class World:
    def __init__(self, lock=None) -> None:  # type: ignore[no-untyped-def]
        self.state = FakeState()
        self.uow = make_uow_factory(self.state)
        self.cipher = FakeCipher()
        self.clock = FrozenClock(NOW)
        self.tokens = FakeTokenEndpoint()
        self.clients = FakeClients()
        self.metrics = FakeMetrics()
        self.cache = FakeToolCache()
        self.service = TokenService(
            self.uow, self.cipher, lock or FakeLock(), lambda cid: f"lock:{cid}", self.clients, FakeDiscovery(),
            self.tokens, self.clock, SequentialIds(9000), self.metrics, self.cache, CATALOG,
        )  # type: ignore[arg-type]  # fmt: skip

    async def add(
        self,
        *,
        app: str = "notion",
        expires_in: timedelta | None = timedelta(hours=8),
        refresh: str | None = "RT-0",
        status: ConnStatus = ConnStatus.ACTIVE,
        first_authorized: datetime | None = None,
        client: str | None = "cl-1",
    ) -> ConnectionRecord:
        conn_id, user = uuid4(), uuid4()
        rec = ConnectionRecord(
            conn_id, user, app, status, "v1", NOW, oauth_client_id=client,
            first_authorized_at=first_authorized or NOW,
            needs_reauth_since=NOW if status is ConnStatus.NEEDS_REAUTH else None,
        )  # fmt: skip
        async with self.uow() as uow:
            await uow.connections.insert(rec)
            await uow.credentials.upsert(self.creds(conn_id, user, "AT-0", refresh, expires_in))
            await uow.commit()
        return rec

    def creds(
        self,
        conn_id: UUID,
        user: UUID,
        access: str,
        refresh: str | None,
        expires_in: timedelta | None,
    ) -> CredentialRecord:
        return CredentialRecord(
            conn_id,
            self.cipher.encrypt(access.encode(), aad_credentials(conn_id, user, "access")),
            self.cipher.encrypt(refresh.encode(), aad_credentials(conn_id, user, "refresh"))
            if refresh
            else None,
            NOW + expires_in if expires_in is not None else None,
            self.clock.now(),
        )

    def stored(self, conn: ConnectionRecord) -> tuple[str, str | None]:
        c = self.state.credentials[conn.id]
        access = self.cipher.decrypt(
            c.access_token, aad_credentials(conn.id, conn.user_id, "access")
        ).decode()
        refresh = (
            self.cipher.decrypt(
                c.refresh_token, aad_credentials(conn.id, conn.user_id, "refresh")
            ).decode()
            if c.refresh_token
            else None
        )
        return access, refresh


async def test_a_valid_token_is_returned_without_a_refresh() -> None:
    w = World()
    conn = await w.add()
    assert (
        await w.service.get_fresh_token(conn)
    ).access_token == "AT-0" and w.tokens.refreshes == []


async def test_a_token_inside_the_skew_is_refreshed_merged_and_stored() -> None:
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))
    w.tokens.refresh_expires = NOW + timedelta(hours=8)
    tokens = await w.service.get_fresh_token(conn)
    assert (tokens.access_token, tokens.refresh_token) == ("AT-1", "RT-1")
    assert w.tokens.refreshes == [{"app": "notion", "client_id": "cl-1", "refresh_token": "RT-0"}]
    assert w.stored(conn) == ("AT-1", "RT-1")
    assert [e.kind for e in w.state.events] == ["refreshed"] and (
        "notion",
        "ok",
    ) in w.metrics.refresh_events
    assert w.state.credentials[conn.id].expires_at == NOW + timedelta(hours=8)


async def test_force_refreshes_a_valid_token_and_a_response_without_a_refresh_token_keeps_the_old_one() -> (
    None
):
    w = World()
    conn = await w.add()

    async def refresh(app, client, meta, token):  # type: ignore[no-untyped-def]
        from connector.oauth.domain.tokens import TokenSet

        return TokenSet("AT-new", None, None, None)

    w.tokens.refresh = refresh  # type: ignore[method-assign]
    tokens = await w.service.get_fresh_token(conn, force=True)
    assert (
        tokens.access_token == "AT-new" and tokens.refresh_token == "RT-0"
    )  # merge_refresh keeps the old one
    assert w.stored(conn) == ("AT-new", "RT-0")


async def test_a_connection_that_needs_reauth_or_has_no_credentials_or_no_refresh_token_cannot_refresh() -> (
    None
):
    w = World()
    bad = await w.add(status=ConnStatus.NEEDS_REAUTH)
    with pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(bad)
    gone = replace(await w.add(), id=uuid4())  # no credentials row for this id
    with pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(gone)
    no_refresh = await w.add(expires_in=timedelta(minutes=1), refresh=None)
    with pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(no_refresh)
    assert w.tokens.refreshes == []


async def test_an_unusable_client_means_needs_reauth_without_calling_the_app() -> None:
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))
    w.clients.gone.add("cl-1")
    with pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(conn)
    assert w.tokens.refreshes == []
    assert w.state.connections[conn.id].status is ConnStatus.NEEDS_REAUTH
    assert w.state.events[-1].details == {"reason": "client_gone"}
    assert (
        w.state.outbox[-1][1].topic == "connector.needs_reauth"
        and await w.cache.generation(conn.user_id) == 1
    )


@pytest.mark.parametrize(
    ("age_days", "reason"), [(30, "invalid_grant"), (179, "invalid_grant"), (180, "expired")]
)
async def test_a_rejected_refresh_token_is_final(age_days: int, reason: str) -> None:
    w = World()
    conn = await w.add(
        expires_in=timedelta(minutes=1), first_authorized=NOW - timedelta(days=age_days)
    )
    w.tokens.refresh_fail = RefreshRejected("no")
    with pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(conn)
    assert w.state.events[-1].details == {"reason": reason}
    assert (
        w.state.connections[conn.id].status is ConnStatus.NEEDS_REAUTH
        and ("notion", "rejected") in w.metrics.refresh_events
    )
    with pytest.raises(NeedsReauth):  # and it is not tried again
        await w.service.get_fresh_token(w.state.connections[conn.id])
    assert len(w.tokens.refreshes) == 1


async def test_a_rejected_client_is_marked_broken() -> None:
    from connector.platform.records import OAuthClientRecord

    w = World()
    async with w.uow() as uow:
        await uow.oauth_clients.upsert(OAuthClientRecord("notion", "cl-1", None, "dcr", {}, NOW))
        await uow.commit()
    conn = await w.add(expires_in=timedelta(minutes=1))
    w.tokens.refresh_fail = ClientRejected("no")
    with structlog.testing.capture_logs() as logs, pytest.raises(NeedsReauth):
        await w.service.get_fresh_token(conn)
    assert w.state.oauth_clients[("notion", "cl-1")].broken_at == NOW and w.metrics.broken == [
        "notion"
    ]
    assert w.state.events[-1].details == {"reason": "client_gone"}
    assert any(e["event"] == "oauth_client_broken" and e["log_level"] == "critical" for e in logs)


@pytest.mark.parametrize("error", [AppUnavailable("x"), AppRateLimited("x"), CallTimeout("x")])
async def test_temporary_failures_propagate_and_change_nothing(error: Exception) -> None:
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))
    w.tokens.refresh_fail = error
    with pytest.raises(type(error)):
        await w.service.get_fresh_token(conn)
    assert w.state.connections[conn.id].status is ConnStatus.ACTIVE and w.state.events == []
    assert (
        w.stored(conn) == ("AT-0", "RT-0") and ("notion", "unavailable") in w.metrics.refresh_events
    )


async def test_when_the_lock_is_held_elsewhere_the_finished_refresh_is_used() -> None:
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))

    async def other_instance_finishes() -> None:
        async with w.uow() as uow:
            await uow.credentials.upsert(
                w.creds(conn.id, conn.user_id, "AT-other", "RT-other", timedelta(hours=8))
            )
            await uow.commit()

    w.service._lock = DeniedLock(other_instance_finishes)  # type: ignore[assignment]
    assert (
        await w.service.get_fresh_token(conn)
    ).access_token == "AT-other" and w.tokens.refreshes == []


async def test_when_the_lock_is_held_elsewhere_and_nothing_changed_the_call_is_retryable() -> None:
    w = World(lock=DeniedLock())
    conn = await w.add(expires_in=timedelta(minutes=1))
    with pytest.raises(AppUnavailable):
        await w.service.get_fresh_token(conn)
    assert w.tokens.refreshes == []


async def test_a_refresh_that_someone_else_finished_while_we_waited_for_the_lock_is_not_repeated() -> (
    None
):
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))
    real_hold = w.service._lock.hold

    @asynccontextmanager
    async def hold(key, ttl_ms, wait_ms):  # type: ignore[no-untyped-def]
        async with w.uow() as uow:  # the other instance refreshed before we got the lock
            await uow.credentials.upsert(
                w.creds(conn.id, conn.user_id, "AT-theirs", "RT-theirs", timedelta(hours=8))
            )
            await uow.commit()
        async with real_hold(key, ttl_ms, wait_ms) as got:
            yield got

    w.service._lock.hold = hold  # type: ignore[method-assign]
    assert (await w.service.get_fresh_token(conn, force=True)).access_token == "AT-theirs"
    assert w.tokens.refreshes == []


async def test_a_commit_that_fails_twice_is_critical_and_retryable_a_commit_that_fails_once_is_retried() -> (
    None
):
    w = World()
    conn = await w.add(expires_in=timedelta(minutes=1))
    real = w.service._uow_factory
    fails = {"left": 2}

    def flaky():  # type: ignore[no-untyped-def]
        uow = real()
        original = uow.commit

        async def commit() -> None:
            writes_new_tokens = (
                uow._work is not None
                and conn.id in uow._work.credentials
                and uow._work.credentials[conn.id] != w.state.credentials[conn.id]
            )
            if writes_new_tokens and fails["left"] > 0:
                fails["left"] -= 1
                raise RuntimeError("db down")
            await original()

        uow.commit = commit  # type: ignore[method-assign]
        return uow

    w.service._uow_factory = flaky  # type: ignore[assignment]
    with structlog.testing.capture_logs() as logs, pytest.raises(AppUnavailable):
        await w.service.get_fresh_token(conn)
    assert [e["event"] for e in logs].count("refresh_commit_retry") == 2
    assert any(e["event"] == "refresh_commit_failed" and e["log_level"] == "critical" for e in logs)
    assert w.stored(conn) == ("AT-0", "RT-0")
    fails["left"] = 1  # one failure, then success
    tokens = await w.service.get_fresh_token(conn)
    assert tokens.access_token == "AT-2" and w.stored(conn) == ("AT-2", "RT-2")
