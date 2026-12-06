"""ListConnections and Disconnect with the in-memory fakes."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.connections import Disconnect, ListConnections
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.loader import load_catalog
from connector.connectors.use_cases import ListApps
from connector.oauth.adapters.client_store import EnvClientResolver
from connector.platform.aad import aad_credentials, aad_job_payload
from connector.platform.context import RequestContext
from connector.platform.errors import NotConnected
from connector.platform.limits import PlanLimits
from connector.platform.plan_gate import PlanGate
from connector.platform.records import ConnectionRecord, CredentialRecord, Sealed
from connector.platform.uuid7 import SequentialIds
from tests.fakes.ports import (
    FakeCipher,
    FakeDeletedUserCache,
    FakeEntitlements,
    FakeLimitsCache,
    FakeState,
    FakeToolCache,
    make_uow_factory,
)
from tests.support.clock import FrozenClock
from tests.support.containers import ROOT, make_settings

NOW = datetime(2026, 12, 1, 9, tzinfo=UTC)
CATALOG = load_catalog(ROOT / "connectors")


class World:
    def __init__(self) -> None:
        self.state = FakeState()
        self.uow = make_uow_factory(self.state)
        self.cipher = FakeCipher()
        self.cache = FakeToolCache()
        self.clock = FrozenClock(NOW)
        self.disconnect = Disconnect(
            self.uow, self.cipher, SequentialIds(1000), self.clock, self.cache, CATALOG
        )  # type: ignore[arg-type]
        self.ent = FakeEntitlements(PlanLimits(2, 0))
        self.list_apps = ListApps(
            CATALOG,
            self.uow,
            PlanGate(self.ent, FakeLimitsCache()),
            EnvClientResolver(make_settings()),
            DeletedUsers(self.uow, FakeDeletedUserCache()),
        )
        self.list_connections = ListConnections(
            CATALOG, self.uow, DeletedUsers(self.uow, FakeDeletedUserCache())
        )

    def ctx(self, user: UUID) -> RequestContext:
        return RequestContext(correlation_id="c1", user_id=user)

    async def add(
        self,
        user: UUID,
        app: str,
        status: ConnStatus = ConnStatus.ACTIVE,
        age: int = 0,
        with_creds: bool = True,
    ) -> UUID:
        conn_id = uuid4()
        async with self.uow() as uow:
            await uow.connections.insert(
                ConnectionRecord(
                    conn_id,
                    user,
                    app,
                    status,
                    "v1",
                    NOW + timedelta(days=age),
                    account_label="me",
                    needs_reauth_since=NOW if status is ConnStatus.NEEDS_REAUTH else None,
                )  # fmt: skip
            )
            if with_creds:
                await uow.credentials.upsert(
                    CredentialRecord(
                        conn_id,
                        self.cipher.encrypt(b"AT", aad_credentials(conn_id, user, "access")),
                        self.cipher.encrypt(b"RT", aad_credentials(conn_id, user, "refresh")),
                        None,
                        NOW,
                    )
                )
            await uow.commit()
        return conn_id


async def test_list_connections_newest_first_and_live_only() -> None:
    w, user = World(), uuid4()
    old = await w.add(user, "github", age=0)
    new = await w.add(user, "notion", age=2)
    await w.disconnect(w.ctx(user), old)
    again = await w.add(user, "github", age=1)
    await w.add(uuid4(), "github")
    rows = await w.list_connections(user)
    assert [r.id for r in rows] == [new, again]
    assert rows[0].app_name == "Notion" and rows[0].status == "active"
    assert not any(
        hasattr(r, f)
        for r in rows
        for f in ("access_token", "refresh_token", "credentials", "key_id")
    )


async def test_list_apps_counts_and_statuses() -> None:
    w, user = World(), uuid4()
    await w.add(user, "github")
    await w.add(user, "notion", ConnStatus.NEEDS_REAUTH)
    view = await w.list_apps(user)
    assert (view.connections_used, view.connections_allowed) == (2, 2)
    assert {a.app_id: a.status for a in view.apps} == {"github": "active", "notion": "needs_reauth"}
    w.ent.limits = PlanLimits(-1, 0)
    w2 = World()
    w2.ent.limits = PlanLimits(-1, 0)
    assert (await w2.list_apps(uuid4())).connections_allowed is None


async def test_disconnect_does_everything_in_one_transaction() -> None:
    w, user = World(), uuid4()
    conn = await w.add(user, "github")
    assert await w.disconnect(w.ctx(user), conn) is True
    s = w.state
    assert (
        s.connections[conn].status is ConnStatus.REVOKED and s.connections[conn].revoked_at == NOW
    )
    assert conn not in s.credentials
    (job,) = s.jobs.values()
    assert job.kind == "revoke" and job.max_attempts == 6 and job.dedupe_key == f"revoke:{conn}"
    assert job.payload_sealed is not None
    plain = w.cipher.decrypt(job.payload_sealed, aad_job_payload("revoke", f"revoke:{conn}"))  # type: ignore[arg-type]
    assert b'"access_token": "AT"' in plain and b'"refresh_token": "RT"' in plain
    assert [e.kind for e in s.events] == ["revoked"] and s.events[0].details == {
        "reason": "user",
        "actor": "user",
    }
    assert len(s.outbox) == 1 and s.outbox[0][1].topic == "connector.disconnected"
    assert await w.cache.generation(user) == 1


async def test_disconnect_is_idempotent_and_owner_checked() -> None:
    w, user = World(), uuid4()
    conn = await w.add(user, "github")
    assert await w.disconnect(w.ctx(user), conn) is True
    snapshot = (
        len(w.state.jobs),
        len(w.state.events),
        len(w.state.outbox),
        await w.cache.generation(user),
    )
    assert await w.disconnect(w.ctx(user), conn) is False
    assert (
        len(w.state.jobs),
        len(w.state.events),
        len(w.state.outbox),
        await w.cache.generation(user),
    ) == snapshot
    other = await w.add(uuid4(), "notion")
    for target, who in ((other, user), (uuid4(), user)):
        with pytest.raises(NotConnected):
            await w.disconnect(w.ctx(who), target)
    assert w.state.connections[other].status is ConnStatus.ACTIVE
    with pytest.raises(NotConnected):
        await w.disconnect(RequestContext(correlation_id="c"), conn)  # no user at all


async def test_disconnect_reason_and_actor_are_recorded() -> None:
    w, user = World(), uuid4()
    conn = await w.add(user, "github")
    await w.disconnect(w.ctx(user), conn, reason="purge", actor="system")
    assert w.state.events[0].details == {"reason": "purge", "actor": "system"}
    assert b'"reason":"purge"' in w.state.outbox[0][1].payload


async def test_a_connection_without_credentials_still_disconnects_without_a_job() -> None:
    w, user = World(), uuid4()
    conn = await w.add(user, "github", with_creds=False)
    assert await w.disconnect(w.ctx(user), conn) is True
    assert w.state.jobs == {} and w.state.connections[conn].status is ConnStatus.REVOKED


async def test_unreadable_credentials_do_not_block_a_disconnect() -> None:
    w, user = World(), uuid4()
    conn = await w.add(user, "github")
    async with w.uow() as uow:
        await uow.credentials.upsert(
            CredentialRecord(conn, Sealed("other-key", b"x" * 40), None, None, NOW)
        )
        await uow.commit()
    assert await w.disconnect(w.ctx(user), conn) is True
    assert w.state.jobs == {} and conn not in w.state.credentials
