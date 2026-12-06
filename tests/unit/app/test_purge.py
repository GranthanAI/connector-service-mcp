"""PurgeUser and the DeletedUsers gate over the in-memory fakes (the Postgres behaviour is in test_purge.py)."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.connections import Disconnect, ListConnections
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connections.use_cases.purge import CONSUMER, PurgeUser
from connector.connectors.loader import load_catalog
from connector.connectors.use_cases import ListApps
from connector.oauth.adapters.client_store import EnvClientResolver
from connector.platform.aad import aad_credentials
from connector.platform.context import RequestContext
from connector.platform.errors import AccountDeleted
from connector.platform.limits import PlanLimits
from connector.platform.plan_gate import PlanGate
from connector.platform.records import ConnectionRecord, CredentialRecord, ToolCallRecord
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
        self.cipher, self.cache, self.clock = FakeCipher(), FakeToolCache(), FrozenClock(NOW)
        self.deleted_cache = FakeDeletedUserCache()
        self.gate = DeletedUsers(self.uow, self.deleted_cache)
        self.disconnect = Disconnect(
            self.uow, self.cipher, SequentialIds(1000), self.clock, self.cache, CATALOG
        )  # type: ignore[arg-type]
        self.purge = PurgeUser(self.uow, self.disconnect, self.gate, self.cache, self.clock)
        self.list_apps = ListApps(
            CATALOG, self.uow, PlanGate(FakeEntitlements(PlanLimits(2, 0)), FakeLimitsCache()),
            EnvClientResolver(make_settings()), self.gate,
        )  # fmt: skip
        self.list_connections = ListConnections(CATALOG, self.uow, self.gate)

    async def add(self, user: UUID, app: str, age: int = 0) -> UUID:
        conn_id = uuid4()
        async with self.uow() as uow:
            await uow.connections.insert(
                ConnectionRecord(conn_id, user, app, ConnStatus.ACTIVE, "v1", NOW + timedelta(days=age), account_label="me", account_ref="ref")
            )  # fmt: skip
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


async def test_purge_revokes_and_strips_every_connection_and_leaves_a_tombstone() -> None:
    w, user = World(), uuid4()
    await w.add(user, "github")
    await w.add(user, "notion", age=1)
    result = await w.purge(user, "e1")
    assert result.connections == 2 and not result.already_done
    conns = list(w.state.connections.values())
    assert {c.status for c in conns} == {ConnStatus.REVOKED}
    assert all(c.account_label is None and c.account_ref is None for c in conns)
    assert w.state.credentials == {}
    assert sorted(e.kind for e in w.state.events) == ["purged", "purged"]
    assert [j.kind for j in w.state.jobs.values()] == [
        "revoke"
    ]  # GitHub only: Notion has no revoke call
    assert w.state.deleted[user].purged_at == NOW and (CONSUMER, "e1") in w.state.inbox
    assert await w.gate.is_deleted(user)


async def test_replay_and_a_second_event_do_nothing() -> None:
    w, user = World(), uuid4()
    await w.add(user, "github")
    await w.purge(user, "e1")
    events, jobs, outbox = len(w.state.events), len(w.state.jobs), len(w.state.outbox)
    assert (await w.purge(user, "e1")).already_done
    assert (await w.purge(user, "e2")).connections == 0
    assert (len(w.state.events), len(w.state.jobs), len(w.state.outbox)) == (events, jobs, outbox)
    assert w.state.deleted[user].event_id == "e1"


async def test_audit_rows_are_anonymised_in_batches() -> None:
    w, user, other = World(), uuid4(), uuid4()
    rows = [
        ToolCallRecord(uuid4(), NOW, owner, None, "github", "github__x", "read", "ok", 1, 1, False, None, None)
        for owner in [user] * 2500 + [other] * 3
    ]  # fmt: skip
    w.state.tool_calls.extend(rows)
    purge = PurgeUser(w.uow, w.disconnect, w.gate, w.cache, w.clock, null_batch=1000)
    result = await purge(user, "e3")
    assert result.audit_rows == 2500
    assert sum(1 for r in w.state.tool_calls if r.user_id == user) == 0
    assert sum(1 for r in w.state.tool_calls if r.user_id == other) == 3
    assert len(w.state.tool_calls) == 2503  # nothing deleted, only anonymised


async def test_idempotency_keys_of_the_user_go_and_others_stay() -> None:
    w, user, other = World(), uuid4(), uuid4()
    async with w.uow() as uow:
        await uow.idempotency.begin(f"{user}:/x", "k", "h", NOW, 30)
        await uow.idempotency.begin(f"{other}:/x", "k", "h", NOW, 30)
        await uow.commit()
    result = await w.purge(user, "e4")
    assert result.idempotency_keys == 1
    assert list(w.state.idempotency) == [(f"{other}:/x", "k")]


async def test_a_deleted_user_sees_no_connections_and_no_apps_connected() -> None:
    w, user = World(), uuid4()
    await w.add(user, "github")
    assert len(await w.list_connections(user)) == 1
    async with (
        w.uow() as uow
    ):  # a tombstone without a purge: the refusals do not wait for the purge to finish
        await uow.deleted_users.tombstone(user, "e5", NOW)
        await uow.commit()
    w.deleted_cache.values.clear()
    assert await w.list_connections(user) == []
    apps = await w.list_apps(user)
    assert {a.status for a in apps.apps} == {"not_connected"} and apps.connections_used == 0


async def test_ensure_active_refuses_and_caches() -> None:
    w, user, stranger = World(), uuid4(), uuid4()
    await w.gate.ensure_active(stranger)  # fine, and now cached as "not deleted"
    assert w.deleted_cache.values[stranger] is False
    await w.purge(user, "e6")
    with pytest.raises(AccountDeleted) as err:
        await w.gate.ensure_active(user)
    assert err.value.code == "USER_DELETED" and err.value.http_status == 403


async def test_a_dead_cache_reads_the_table() -> None:
    w, user = World(), uuid4()
    await w.purge(user, "e7")
    w.deleted_cache.down = True
    assert await w.gate.is_deleted(user) is True
    assert await w.gate.is_deleted(uuid4()) is False


async def test_the_tool_generation_is_bumped() -> None:
    w, user = World(), uuid4()
    await w.add(user, "github")
    before = await w.cache.generation(user)
    await w.purge(user, "e8")
    assert await w.cache.generation(user) > before


async def test_a_purge_of_one_user_never_touches_another() -> None:
    w, user, other = World(), uuid4(), uuid4()
    await w.add(user, "github")
    keep = await w.add(other, "github")
    await w.purge(user, "e9")
    assert w.state.connections[keep].status is ConnStatus.ACTIVE
    assert w.state.connections[keep].account_label == "me"
    assert keep in w.state.credentials and RequestContext  # the other user's tokens are still there
