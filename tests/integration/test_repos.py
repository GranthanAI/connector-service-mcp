"""Every repository method, through SqlUnitOfWork as the runtime role (connector_app) on a migrated throwaway DB."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.platform.db.repos.connections import to_domain
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.errors import AlreadyConnected
from connector.platform.records import (
    ActionRecord,
    ConnectionEventRecord,
    ConnectionRecord,
    CredentialRecord,
    IdemInProgress,
    IdemMismatch,
    IdemNew,
    IdemReplay,
    JobStatus,
    OAuthClientRecord,
    OutboxRecord,
    Sealed,
)

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def conn_rec(user: UUID | None = None, app: str = "github", **over: object) -> ConnectionRecord:
    base: dict[str, object] = {
        "id": uuid4(), "user_id": user or uuid4(), "app_id": app, "status": ConnStatus.ACTIVE,
        "catalog_version": "v1", "created_at": NOW, "account_label": "octo", "account_ref": "42", "scopes": "repo",
    }  # fmt: skip
    return ConnectionRecord(**{**base, **over})  # type: ignore[arg-type]


def creds(conn_id: UUID, key_id: str = "k1", refresh: bool = True) -> CredentialRecord:
    return CredentialRecord(
        connection_id=conn_id,
        access_token=Sealed(key_id, b"A" * 40),
        refresh_token=Sealed(key_id, b"R" * 40) if refresh else None,
        expires_at=NOW + timedelta(hours=1),
        updated_at=NOW,
    )


async def test_connections(app_engine: AsyncEngine) -> None:
    user = uuid4()
    a, b = conn_rec(user, "github"), conn_rec(user, "notion", created_at=NOW + timedelta(minutes=1))
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(a)
        await uow.connections.insert(b)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.connections.get(a.id) == a
        assert await uow.connections.get(uuid4()) is None
        assert await uow.connections.get_live(user, "github") == a
        assert await uow.connections.get_live(user, "gitlab") is None
        assert [c.id for c in await uow.connections.list_for_user(user, live_only=True)] == [
            a.id,
            b.id,
        ]

        await uow.connections.update_status(a.id, ConnStatus.NEEDS_REAUTH, NOW + timedelta(hours=1))
        bad = await uow.connections.get(a.id)
        assert bad is not None and bad.status is ConnStatus.NEEDS_REAUTH
        assert bad.needs_reauth_since == NOW + timedelta(hours=1) and bad.revoked_at is None
        await uow.connections.update_status(a.id, ConnStatus.ACTIVE, NOW)
        assert (await uow.connections.get(a.id)).needs_reauth_since is None  # type: ignore[union-attr]
        await uow.connections.update_status(a.id, ConnStatus.REVOKED, NOW + timedelta(hours=2))
        gone = await uow.connections.get(a.id)
        assert (
            gone is not None
            and gone.revoked_at == NOW + timedelta(hours=2)
            and gone.needs_reauth_since is None
        )
        assert await uow.connections.get_live(user, "github") is None
        assert [c.id for c in await uow.connections.list_for_user(user, live_only=True)] == [b.id]
        assert [c.id for c in await uow.connections.list_for_user(user, live_only=False)] == [
            a.id,
            b.id,
        ]

        await uow.connections.update_account(b.id, "workspace", "ws-1", "read")
        await uow.connections.touch([b.id, uuid4()], NOW + timedelta(days=1))
        await uow.connections.touch([], NOW)
        cur = await uow.connections.get(b.id)
        assert cur is not None and (cur.account_label, cur.account_ref, cur.scopes) == (
            "workspace",
            "ws-1",
            "read",
        )
        assert cur.last_used_at == NOW + timedelta(days=1)
        assert to_domain(cur).id == b.id and to_domain(cur).is_live
        # a new live row for the same app is fine once the old one is revoked
        await uow.connections.insert(conn_rec(user, "github"))


async def test_a_duplicate_live_connection_is_already_connected(app_engine: AsyncEngine) -> None:
    user = uuid4()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(conn_rec(user, "github"))
        with pytest.raises(AlreadyConnected):
            await uow.connections.insert(conn_rec(user, "github"))
        # the savepoint kept the transaction usable
        await uow.connections.insert(conn_rec(user, "notion"))
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert len(await uow.connections.list_for_user(user, live_only=True)) == 2


async def test_two_racing_inserts_leave_one_connection(app_engine: AsyncEngine) -> None:
    user = uuid4()

    async def attempt() -> str:
        try:
            async with SqlUnitOfWork(app_engine) as uow:
                await uow.connections.insert(conn_rec(user, "github"))
                await asyncio.sleep(0.05)
                await uow.commit()
            return "ok"
        except (AlreadyConnected, DBAPIError):
            return "refused"

    results = await asyncio.gather(attempt(), attempt())
    assert sorted(results) == ["ok", "refused"]
    async with SqlUnitOfWork(app_engine) as uow:
        assert len(await uow.connections.list_for_user(user, live_only=True)) == 1


async def test_rollback_without_commit(app_engine: AsyncEngine) -> None:
    rec = conn_rec()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(rec)
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.connections.get(rec.id) is None
    with pytest.raises(RuntimeError):
        async with SqlUnitOfWork(app_engine) as uow:
            await uow.connections.insert(rec)
            await uow.commit()
            raise RuntimeError("after commit")
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.connections.get(rec.id) is not None  # committed work stays


async def test_for_update_blocks_a_second_transaction(app_engine: AsyncEngine) -> None:
    rec = conn_rec()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(rec)
        await uow.credentials.upsert(creds(rec.id))
        await uow.commit()

    async with SqlUnitOfWork(app_engine) as first:
        assert await first.connections.get(rec.id, for_update=True) is not None
        assert await first.credentials.get(rec.id, for_update=True) is not None
        async with SqlUnitOfWork(app_engine, lock_timeout_ms=300) as second:
            with pytest.raises(DBAPIError, match="lock timeout|could not obtain lock"):
                await second.connections.get(rec.id, for_update=True)
        async with SqlUnitOfWork(app_engine, lock_timeout_ms=300) as third:
            with pytest.raises(DBAPIError, match="lock timeout|could not obtain lock"):
                await third.credentials.get(rec.id, for_update=True)
        async with SqlUnitOfWork(app_engine, lock_timeout_ms=300) as plain:
            assert await plain.connections.get(rec.id) is not None  # a plain read is not blocked
    async with SqlUnitOfWork(app_engine) as after:  # the lock is gone with the first transaction
        assert await after.connections.get(rec.id, for_update=True) is not None


async def test_credentials_and_iter_by_key(app_engine: AsyncEngine) -> None:
    user = uuid4()
    ids = []
    async with SqlUnitOfWork(app_engine) as uow:
        for i in range(5):
            rec = conn_rec(user, f"app{i}x")
            ids.append(rec.id)
            await uow.connections.insert(rec)
            await uow.credentials.upsert(creds(rec.id, key_id="kiter", refresh=i % 2 == 0))
        other = conn_rec(user, "other")
        await uow.connections.insert(other)
        await uow.credentials.upsert(creds(other.id, key_id="kelse"))
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        got = await uow.credentials.get(ids[0])
        assert got == creds(ids[0], key_id="kiter")
        no_refresh = await uow.credentials.get(ids[1])
        assert no_refresh is not None and no_refresh.refresh_token is None
        seen: list[UUID] = []
        sizes: list[int] = []
        async for page in uow.credentials.iter_by_key("kiter", 2):
            sizes.append(len(page))
            seen.extend(c.connection_id for c in page)
        assert sizes == [2, 2, 1] and sorted(seen) == sorted(ids)
        assert other.id not in seen
        # re-sealing while iterating does not revisit rows
        reseen: list[UUID] = []
        async for page in uow.credentials.iter_by_key("kiter", 2):
            for c in page:
                reseen.append(c.connection_id)
                await uow.credentials.upsert(creds(c.connection_id, key_id="knew"))
        assert sorted(reseen) == sorted(ids)
        assert [p async for p in uow.credentials.iter_by_key("kiter", 10)] == []
        await uow.credentials.delete(ids[0])
        assert await uow.credentials.get(ids[0]) is None
        await uow.credentials.delete(ids[0])  # deleting nothing is fine


async def test_a_connection_with_credentials_survives_only_with_its_parent(
    app_engine: AsyncEngine,
) -> None:
    with pytest.raises(DBAPIError):  # credentials need a connection row (foreign key)
        async with SqlUnitOfWork(app_engine) as uow:
            await uow.credentials.upsert(creds(uuid4()))


async def test_oauth_clients(app_engine: AsyncEngine) -> None:
    app = f"dcr{uuid4().hex[:8]}"
    uris = ("https://a.example/cb", "https://b.example/cb")
    rec = OAuthClientRecord(
        app, "client-1", Sealed("kc", b"S" * 30), "dcr", {"issuer": "https://x", "n": 1}, NOW,
        redirect_uris=uris, issuer="https://x",
    )  # fmt: skip
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.oauth_clients.get(app) is None
        await uow.oauth_clients.upsert(rec)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.oauth_clients.get(app) == rec
        assert await uow.oauth_clients.get_by_id(app, "client-1") == rec
        assert await uow.oauth_clients.get_by_id(app, "nope") is None
        # a second client becomes the current one; the first is kept (grants made under it still need it)
        second = OAuthClientRecord(
            app, "client-2", None, "manual", {}, NOW + timedelta(minutes=1), issuer="https://x"
        )
        await uow.oauth_clients.upsert(second)
        cur = await uow.oauth_clients.get(app)
        assert cur is not None and cur.client_id == "client-2" and cur.client_secret is None
        old = await uow.oauth_clients.get_by_id(app, "client-1")
        assert (
            old is not None and old.client_secret == rec.client_secret and old.is_current is False
        )
        assert [c.client_id for c in await uow.oauth_clients.list_for_app(app)] == [
            "client-1",
            "client-2",
        ]
        # switching back, and marking one broken
        await uow.oauth_clients.set_current(app, "client-1")
        assert (await uow.oauth_clients.get(app)).client_id == "client-1"  # type: ignore[union-attr]
        await uow.oauth_clients.mark_broken(app, "client-1", NOW + timedelta(hours=1))
        broken = await uow.oauth_clients.get_by_id(app, "client-1")
        assert broken is not None and broken.broken_at == NOW + timedelta(hours=1)
        seen = [
            c.client_id
            for page in [p async for p in uow.oauth_clients.iter_by_key("kc", 5)]
            for c in page
        ]
        assert seen == ["client-1"]  # the sealed secret is still under key kc
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:  # two current clients for one app are impossible
        with pytest.raises(DBAPIError):
            async with uow._conn.begin_nested():  # type: ignore[union-attr]
                import sqlalchemy as sa

                from connector.platform.db import tables

                await uow._conn.execute(  # type: ignore[union-attr]
                    sa.update(tables.oauth_clients)
                    .where(tables.oauth_clients.c.client_id == "client-2")
                    .values(is_current=True)
                )


async def test_connection_grants_and_refresh_candidates(app_engine: AsyncEngine) -> None:
    user = uuid4()
    soon, idle, fresh, nrt = uuid4(), uuid4(), uuid4(), uuid4()
    async with SqlUnitOfWork(app_engine) as uow:
        for cid, app, used in (
            (soon, "a1x", NOW),
            (idle, "a2x", None),
            (fresh, "a3x", NOW),
            (nrt, "a4x", NOW),
        ):
            await uow.connections.insert(conn_rec(user, app, id=cid, last_used_at=used, oauth_client_id="cl-1",
                                                  first_authorized_at=NOW - timedelta(days=30)))  # fmt: skip
        await uow.credentials.upsert(
            creds(soon, "k1").__class__(
                soon,
                Sealed("k1", b"A" * 40),
                Sealed("k1", b"R" * 40),
                NOW + timedelta(minutes=5),
                NOW,
            )
        )
        await uow.credentials.upsert(
            creds(idle, "k1").__class__(
                idle,
                Sealed("k1", b"A" * 40),
                Sealed("k1", b"R" * 40),
                NOW + timedelta(hours=7),
                NOW - timedelta(days=22),
            )
        )
        await uow.credentials.upsert(
            creds(fresh, "k1").__class__(
                fresh,
                Sealed("k1", b"A" * 40),
                Sealed("k1", b"R" * 40),
                NOW + timedelta(hours=7),
                NOW,
            )
        )
        await uow.credentials.upsert(
            creds(nrt, "k1").__class__(
                nrt,
                Sealed("k1", b"A" * 40),
                None,
                NOW + timedelta(minutes=5),
                NOW - timedelta(days=60),
            )
        )
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        got = await uow.connections.get(soon)
        assert (
            got is not None
            and got.oauth_client_id == "cl-1"
            and got.first_authorized_at == NOW - timedelta(days=30)
        )
        await uow.connections.update_grant(soon, "cl-2", NOW)
        regranted = await uow.connections.get(soon)
        assert regranted is not None and (
            regranted.oauth_client_id,
            regranted.first_authorized_at,
        ) == ("cl-2", NOW)
        found = await uow.connections.refresh_candidates(
            used_since=NOW - timedelta(days=7), expiring_before=NOW + timedelta(minutes=10),
            idle_before=NOW - timedelta(days=21), limit=10,
        )  # fmt: skip
        mine = [c.id for c in found if c.user_id == user]
        assert mine == [
            idle,
            soon,
        ]  # oldest refresh first; fresh (not expiring) and no-refresh-token are left out
        capped = await uow.connections.refresh_candidates(
            used_since=NOW - timedelta(days=7), expiring_before=NOW + timedelta(minutes=10),
            idle_before=NOW - timedelta(days=21), limit=1,
        )  # fmt: skip
        assert len(capped) == 1


async def test_connection_events(app_engine: AsyncEngine) -> None:
    rec = conn_rec()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(rec)
        for i, kind in enumerate(["connected", "refreshed", "revoked"]):
            await uow.conn_events.insert(
                ConnectionEventRecord(
                    uuid4(), rec.id, rec.user_id, kind, NOW + timedelta(minutes=i), {"i": i}, "cid"
                )
            )
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        events = await uow.conn_events.list_for_connection(rec.id, 2)
        assert [e.kind for e in events] == ["revoked", "refreshed"]
        assert events[0].details == {"i": 2} and events[0].correlation_id == "cid"


async def test_outbox(app_engine: AsyncEngine) -> None:
    topic = f"t{uuid4().hex[:8]}"
    async with SqlUnitOfWork(app_engine) as uow:
        for i in range(3):
            await uow.outbox.add(
                OutboxRecord(topic, "u1", "connector.connected", f"p{i}".encode(), {"h": "1"})
            )
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        mine = [r for r in await uow.outbox.fetch_unpublished(1000) if r.record.topic == topic]
        assert [r.record.payload for r in mine] == [b"p0", b"p1", b"p2"] and mine[
            0
        ].record.headers == {"h": "1"}
        await uow.outbox.mark_published([mine[0].id, mine[1].id], NOW)
        await uow.outbox.mark_published([], NOW)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        left = [r for r in await uow.outbox.fetch_unpublished(1000) if r.record.topic == topic]
        assert [r.record.payload for r in left] == [b"p2"]


async def test_two_relays_never_take_the_same_outbox_row(app_engine: AsyncEngine) -> None:
    topic = f"t{uuid4().hex[:8]}"
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.outbox.add(OutboxRecord(topic, "u", "e", b"1"))
        await uow.outbox.add(OutboxRecord(topic, "u", "e", b"2"))
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as a, SqlUnitOfWork(app_engine) as b:
        ra = [r for r in await a.outbox.fetch_unpublished(1) if r.record.topic == topic]
        rb = [r for r in await b.outbox.fetch_unpublished(1) if r.record.topic == topic]
        assert not ({r.id for r in ra} & {r.id for r in rb})


async def test_inbox_claims_once(app_engine: AsyncEngine) -> None:
    ev = uuid4().hex
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.inbox.claim("user-consumer", ev) is True
        assert await uow.inbox.claim("user-consumer", ev) is False
        assert await uow.inbox.claim("other-consumer", ev) is True
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.inbox.claim("user-consumer", ev) is False


async def test_idempotency(app_engine: AsyncEngine) -> None:
    key = uuid4().hex
    async with SqlUnitOfWork(app_engine) as uow:
        assert isinstance(await uow.idempotency.begin("s", key, "h1", NOW, 30), IdemNew)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert isinstance(
            await uow.idempotency.begin("s", key, "h1", NOW + timedelta(seconds=5), 30),
            IdemInProgress,
        )
        assert isinstance(await uow.idempotency.begin("s", key, "other", NOW, 30), IdemMismatch)
        # the first attempt died: after its lock ran out, it can be taken over
        assert isinstance(
            await uow.idempotency.begin("s", key, "h1", NOW + timedelta(seconds=31), 30), IdemNew
        )
        await uow.idempotency.complete("s", key, 201, {"id": "x"})
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        replay = await uow.idempotency.begin("s", key, "h1", NOW, 30)
        assert replay == IdemReplay(201, {"id": "x"})
        assert isinstance(await uow.idempotency.begin("other-scope", key, "h1", NOW, 30), IdemNew)
        assert await uow.idempotency.delete_older_than(datetime(2000, 1, 1, tzinfo=UTC)) == 0
        assert await uow.idempotency.delete_older_than(NOW + timedelta(days=1)) >= 2


async def test_jobs_lifecycle(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    sealed = Sealed("kj", b"X" * 50)
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.jobs.enqueue(
            kind, {"a": 1}, NOW, dedupe_key=f"{kind}:1", payload_sealed=sealed, max_attempts=2
        )
        assert not await uow.jobs.enqueue(
            kind, {"a": 2}, NOW, dedupe_key=f"{kind}:1"
        )  # same dedupe key
        assert await uow.jobs.enqueue(kind, {}, NOW + timedelta(hours=1))  # not due yet
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        due = [j for j in await uow.jobs.claim(100, NOW, 60) if j.kind == kind]
        assert len(due) == 1
        job = due[0]
        assert job.status is JobStatus.RUNNING and job.attempts == 1 and job.payload == {"a": 1}
        assert job.payload_sealed == sealed and job.locked_until == NOW + timedelta(seconds=60)
        assert [
            j for j in await uow.jobs.claim(100, NOW + timedelta(seconds=10), 60) if j.kind == kind
        ] == []
        await uow.jobs.retry_or_die(job.id, "boom " * 200, NOW + timedelta(minutes=5))
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert [
            j for j in await uow.jobs.claim(100, NOW + timedelta(minutes=1), 60) if j.kind == kind
        ] == []
        again = [
            j for j in await uow.jobs.claim(100, NOW + timedelta(minutes=6), 60) if j.kind == kind
        ]
        assert [j.attempts for j in again] == [2] and len(again[0].last_error or "") == 500
        await uow.jobs.retry_or_die(
            again[0].id, "boom", NOW + timedelta(minutes=9)
        )  # attempts == max: dead
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert [
            j
            for j in await uow.jobs.claim(100, NOW + timedelta(minutes=30), 60)
            if j.kind == kind and j.dedupe_key
        ] == []
        await uow.jobs.clear_payload(job.id)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        # the hour-later job runs and completes; a crashed worker's job is re-claimed after its lease ends
        later = [
            j for j in await uow.jobs.claim(100, NOW + timedelta(hours=2), 60) if j.kind == kind
        ]
        assert len(later) == 1
        await uow.jobs.complete(later[0].id)
        await uow.commit()


async def test_jobs_with_a_dead_workers_lease_are_reclaimed(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.jobs.enqueue(kind, {}, NOW)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        first = [j for j in await uow.jobs.claim(100, NOW, 30) if j.kind == kind]
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        second = [
            j for j in await uow.jobs.claim(100, NOW + timedelta(seconds=31), 30) if j.kind == kind
        ]
        assert [j.id for j in second] == [j.id for j in first] and second[0].attempts == 2


async def test_two_workers_claim_different_jobs(app_engine: AsyncEngine) -> None:
    kind = f"k{uuid4().hex[:8]}"
    async with SqlUnitOfWork(app_engine) as uow:
        for _ in range(2):
            await uow.jobs.enqueue(
                kind, {}, NOW - timedelta(days=36500)
            )  # sorts before every other job
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as a, SqlUnitOfWork(app_engine) as b:
        ja = [j for j in await a.jobs.claim(1, NOW, 60) if j.kind == kind]
        jb = [
            j for j in await b.jobs.claim(1, NOW, 60) if j.kind == kind
        ]  # a has not committed: SKIP LOCKED
        assert len(ja) == 1 and len(jb) == 1 and ja[0].id != jb[0].id


async def _action(
    conn: UUID, user: UUID, *, status: str = "pending", message: str | None = None,
    expires: datetime | None = None, decided: datetime | None = None, error: str | None = None,
    key: str = "t1",
) -> ActionRecord:  # fmt: skip
    from connector.actions.domain import ActionStatus

    return ActionRecord(
        uuid4(), user, conn, "github__issue_write", Sealed(key, b"x" * 40), "Create issue 'a'",
        ActionStatus(status), NOW, expires or NOW + timedelta(minutes=10),
        Sealed(key, b"y" * 40) if status == "done" else None, error, message, "conv-1", decided,
        forced_args_applied=True, result_url="https://github.com/o/r/issues/1" if status == "done" else None,
    )  # fmt: skip


async def _connection(app_engine: AsyncEngine, user: UUID) -> UUID:
    conn = uuid4()
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(conn, user, "github", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.commit()
    return conn


async def test_actions_round_trip_with_sealed_blobs_and_every_column(
    app_engine: AsyncEngine,
) -> None:
    user = uuid4()
    conn = await _connection(app_engine, user)
    rec = await _action(conn, user, status="done", message="m-1", decided=NOW)
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.actions.insert(rec)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.actions.get(rec.id) == rec
        assert await uow.actions.get(uuid4()) is None
        changed = replace_record(rec, status_error="X")
        await uow.actions.update(changed)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert (await uow.actions.get(rec.id, for_update=True)).error_code == "X"  # type: ignore[union-attr]


def replace_record(rec: ActionRecord, status_error: str) -> ActionRecord:
    from dataclasses import replace

    return replace(rec, error_code=status_error)


async def test_one_pending_action_per_message_but_decided_ones_do_not_block(
    app_engine: AsyncEngine,
) -> None:
    from connector.platform.errors import ActionAlreadyPending

    user = uuid4()
    conn = await _connection(app_engine, user)
    first = await _action(conn, user, message="m-1")
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.actions.insert(first)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert (await uow.actions.pending_for_message(user, "m-1")).id == first.id  # type: ignore[union-attr]
        with pytest.raises(ActionAlreadyPending):
            await uow.actions.insert(await _action(conn, user, message="m-1"))
        await uow.actions.insert(await _action(conn, user, message="m-2"))  # another message: fine
        await uow.actions.insert(
            await _action(conn, user, message=None)
        )  # no message id: never blocked
        await uow.actions.insert(await _action(conn, user, message=None))
        await uow.actions.insert(
            await _action(conn, user, status="denied", message="m-1", decided=NOW)
        )
        await uow.commit()


async def test_due_actions_writes_since_and_the_erasure_function(
    app_engine: AsyncEngine, migrator_engine: AsyncEngine
) -> None:
    user, other = uuid4(), uuid4()
    conn, other_conn = await _connection(app_engine, user), await _connection(app_engine, other)
    late = await _action(conn, user, expires=NOW - timedelta(minutes=1))
    fresh = await _action(conn, user, expires=NOW + timedelta(minutes=5))
    done = await _action(conn, user, status="done", decided=NOW)
    unknown = await _action(conn, user, status="failed", error="OUTCOME_UNKNOWN", decided=NOW)
    failed = await _action(conn, user, status="failed", error="TOOL_ERROR", decided=NOW)
    old = await _action(conn, user, status="done", decided=NOW - timedelta(days=1))
    theirs = await _action(other_conn, other, status="done", decided=NOW)
    async with SqlUnitOfWork(app_engine) as uow:
        for a in (late, fresh, done, unknown, failed, old, theirs):
            await uow.actions.insert(a)
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        due = await uow.actions.due(NOW, 10)
        assert late.id in {a.id for a in due} and fresh.id not in {a.id for a in due}
        # done and the unknown outcome count; a plain failure and yesterday's write do not
        assert await uow.actions.writes_since(user, NOW - timedelta(hours=1)) == 2
        assert await uow.actions.writes_since(user, NOW - timedelta(days=2)) == 3
    async with SqlUnitOfWork(app_engine) as uow:
        assert await uow.actions.delete_for_user(user) == 6
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert (
            await uow.actions.get(done.id) is None and await uow.actions.get(theirs.id) is not None
        )
    # the runtime role has no DELETE of its own: only the function removes rows
    import sqlalchemy as sa
    from sqlalchemy.exc import DBAPIError

    async with app_engine.begin() as c:
        with pytest.raises(DBAPIError):
            await c.execute(sa.text("DELETE FROM pending_actions WHERE id = :i"), {"i": theirs.id})


async def test_idempotency_rows_older_than_24_hours_are_a_new_request_and_5xx_attempts_can_be_released(
    app_engine: AsyncEngine,
) -> None:
    key = uuid4().hex
    async with SqlUnitOfWork(app_engine) as uow:
        assert isinstance(await uow.idempotency.begin("s24", key, "h1", NOW, 30), IdemNew)
        await uow.idempotency.complete("s24", key, 201, {"id": "x"})
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert isinstance(
            await uow.idempotency.begin("s24", key, "h1", NOW + timedelta(hours=23), 30), IdemReplay
        )
        # a day later the same key (even with another body) starts over instead of replaying or mismatching
        assert isinstance(
            await uow.idempotency.begin("s24", key, "h2", NOW + timedelta(hours=24), 30), IdemNew
        )
        await uow.commit()
    async with SqlUnitOfWork(app_engine) as uow:
        assert isinstance(
            await uow.idempotency.begin("s24", key, "h2", NOW + timedelta(hours=24, seconds=5), 30),
            IdemInProgress,
        )
        await uow.idempotency.release("s24", key)  # the retry-able failure gives the key back
        assert isinstance(
            await uow.idempotency.begin("s24", key, "h3", NOW + timedelta(hours=24, seconds=6), 30),
            IdemNew,
        )
        await uow.idempotency.complete("s24", key, 200, {})
        await uow.idempotency.release("s24", key)  # a finished request is never released
        assert isinstance(
            await uow.idempotency.begin("s24", key, "h3", NOW + timedelta(hours=25), 30), IdemReplay
        )


async def test_job_claims_can_be_limited_to_the_kinds_a_worker_handles(
    app_engine: AsyncEngine,
) -> None:
    mine, theirs = f"k{uuid4().hex[:8]}", f"k{uuid4().hex[:8]}"
    async with SqlUnitOfWork(app_engine) as uow:
        await uow.jobs.enqueue(mine, {}, NOW - timedelta(days=36500))
        await uow.jobs.enqueue(theirs, {}, NOW - timedelta(days=36500))
        got = await uow.jobs.claim(10, NOW, 60, [mine])
        assert [j.kind for j in got] == [mine]
