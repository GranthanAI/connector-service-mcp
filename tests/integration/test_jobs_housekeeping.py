"""The housekeeping jobs on real Postgres: partitions, rekey, idempotency GC, table counts, and the connections gauge."""

import base64
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import sqlalchemy as sa
import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connections.domain import ConnStatus
from connector.jobs.gauge import ConnectionGauge
from connector.jobs.handlers import load_all
from connector.jobs.handlers.housekeeping import SHORT_TTL_SUFFIXES
from connector.jobs.runner import JobRunner
from connector.platform.aad import (
    aad_credentials,
    aad_idempotency,
    aad_job_payload,
    aad_oauth_client,
)
from connector.platform.context import RequestContext
from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
from connector.platform.crypto.rekey import ReencryptOldKeys
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.observability import CONNECTIONS
from connector.platform.records import ConnectionRecord, CredentialRecord, OAuthClientRecord, Sealed
from tests.support import infra
from tests.support.containers import GATEWAY_SECRET
from tests.support.mcp_env import McpEnv, mcp_env
from tests.support.notion_env import NOW

K1 = "k1:" + base64.b64encode(b"A" * 32).decode()
K2 = "k2:" + base64.b64encode(b"B" * 32).decode()


async def run_job(env: McpEnv, kind: str) -> None:
    runner = JobRunner(
        env.container.uow_factory, env.clock, env.container.cipher, load_all(),
        deps=env.container.job_deps,
    )  # fmt: skip
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.jobs.enqueue(
            kind, {}, env.clock.now(), dedupe_key=f"{kind}:{uuid4()}", max_attempts=1
        )
        await uow.commit()
    while await runner.run_once():
        pass


async def one(engine: AsyncEngine, sql: str, **params: object) -> object:
    async with engine.connect() as c:
        return (await c.execute(sa.text(sql), params)).scalar_one()


# ---------- partitions ----------


async def test_partitions_job_creates_the_months_ahead_and_drops_those_past_retention(
    app_engine: AsyncEngine, migrator_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(
        app_engine, valkey_box
    ) as env:  # the clock says 1 December 2026; retention is 3 months
        async with migrator_engine.begin() as c:
            for month in (6, 7, 8, 9):
                start, end = (
                    datetime(2026, month, 1, tzinfo=UTC),
                    datetime(2026, month + 1, 1, tzinfo=UTC),
                )
                await c.execute(
                    sa.text(
                        f"CREATE TABLE IF NOT EXISTS tool_calls_y2026m{month:02d} PARTITION OF tool_calls "
                        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
                    )
                )
            await c.execute(
                sa.text("DROP TABLE IF EXISTS tool_calls_y2027m03")
            )  # a future month went missing

        async def names() -> set[str]:
            async with app_engine.connect() as c:
                rows = await c.execute(
                    sa.text(
                        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                        "WHERE i.inhparent = 'public.tool_calls'::regclass"
                    )
                )
                return {r[0] for r in rows}

        before = await names()
        assert {
            "tool_calls_y2026m06",
            "tool_calls_y2026m09",
        } <= before and "tool_calls_y2027m03" not in before
        await run_job(env, "partitions")
        after = await names()
        assert "tool_calls_y2027m03" in after  # created again, three months ahead
        assert not ({"tool_calls_y2026m06", "tool_calls_y2026m07", "tool_calls_y2026m08"} & after)
        assert "tool_calls_y2026m09" in after  # retention keeps September onwards
        await run_job(env, "partitions")  # idempotent
        assert await names() == after


# ---------- rekey ----------


async def test_rekey_moves_every_sealed_value_to_the_new_key_and_everything_still_decrypts(
    app_engine: AsyncEngine,
) -> None:
    old = AesGcmCipher.from_config(K1)
    rotated = AesGcmCipher.from_config(
        f"{K2},{K1}"
    )  # the new key first, the old one still readable
    only_new = AesGcmCipher.from_config(K2)  # what runs after the old key is removed
    user, conn, app, client_id, dedupe = (
        uuid4(),
        uuid4(),
        f"app{uuid4().hex[:6]}",
        uuid4().hex,
        f"revoke:{uuid4()}",
    )
    scope, idem_key = f"{user}:/connectors/v1/apps/{{app_id}}/connect", "key-1"
    updated = NOW + timedelta(days=3)

    async with SqlUnitOfWork(app_engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(conn, user, "github", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.credentials.upsert(
            CredentialRecord(
                conn,
                old.encrypt(b"access-1", aad_credentials(conn, user, "access")),
                old.encrypt(b"refresh-1", aad_credentials(conn, user, "refresh")),
                NOW + timedelta(hours=8),
                updated,
            )
        )
        await uow.oauth_clients.upsert(
            OAuthClientRecord(
                app,
                client_id,
                old.encrypt(b"client-secret", aad_oauth_client(app, client_id)),
                "dcr",
                {"issuer": "x"},
                NOW,
            )  # fmt: skip
        )
        await uow.jobs.enqueue(
            "revoke", {"app_id": "github"}, NOW, dedupe_key=dedupe,
            payload_sealed=old.encrypt(b'{"access_token": "a"}', aad_job_payload("revoke", dedupe)),
        )  # fmt: skip
        await uow.idempotency.begin(scope, idem_key, "h", NOW, 30)
        sealed = old.encrypt(
            json.dumps({"body": {"url": "x"}}).encode(), aad_idempotency(scope, idem_key)
        )
        await uow.idempotency.complete(
            scope,
            idem_key,
            200,
            {"sealed": base64.b64encode(sealed.blob).decode(), "key_id": sealed.key_id},
        )
        # one value that cannot be read: it is counted, skipped and does not stop the others
        broken = uuid4()
        await uow.connections.insert(
            ConnectionRecord(broken, uuid4(), "github", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.credentials.upsert(
            CredentialRecord(broken, Sealed("k1", b"x" * 40), None, None, updated)
        )
        await uow.commit()

    report = await ReencryptOldKeys(lambda: SqlUnitOfWork(app_engine), rotated, batch=1)()
    assert (report.credentials, report.oauth_clients, report.jobs, report.idempotency) == (
        1,
        1,
        1,
        1,
    )
    assert report.left == 1

    async with SqlUnitOfWork(app_engine) as uow:
        creds = await uow.credentials.get(conn)
        assert (
            creds is not None and creds.key_id == "k2" and creds.updated_at == updated
        )  # "last refreshed" kept
        assert (
            only_new.decrypt(creds.access_token, aad_credentials(conn, user, "access"))
            == b"access-1"
        )
        assert creds.refresh_token is not None
        assert (
            only_new.decrypt(creds.refresh_token, aad_credentials(conn, user, "refresh"))
            == b"refresh-1"
        )
        client = await uow.oauth_clients.get_by_id(app, client_id)
        assert (
            client is not None
            and client.client_secret is not None
            and client.client_secret.key_id == "k2"
        )
        assert (
            only_new.decrypt(client.client_secret, aad_oauth_client(app, client_id))
            == b"client-secret"
        )
        assert client.is_current  # the rest of the row is unchanged
    async with app_engine.connect() as c:
        job = (
            await c.execute(sa.select(tables.jobs).where(tables.jobs.c.dedupe_key == dedupe))
        ).one()
        idem = (
            await c.execute(
                sa.select(tables.idempotency_keys).where(tables.idempotency_keys.c.scope == scope)
            )
        ).one()
    assert job.payload_key_id == "k2"
    assert (
        only_new.decrypt(Sealed("k2", bytes(job.payload_sealed)), aad_job_payload("revoke", dedupe))
        == b'{"access_token": "a"}'
    )
    assert idem.response["key_id"] == "k2"
    plain = only_new.decrypt(
        Sealed("k2", base64.b64decode(idem.response["sealed"])), aad_idempotency(scope, idem_key)
    )
    assert json.loads(plain) == {"body": {"url": "x"}}
    assert idem.status_code == 200

    again = await ReencryptOldKeys(lambda: SqlUnitOfWork(app_engine), rotated)()
    assert again.moved == 0 and again.left == 1  # nothing left to move except the unreadable one


# ---------- idempotency GC ----------


async def test_idempotency_gc_respects_each_routes_ttl(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        connect = f"{user}:/connectors/v1/apps/{{app_id}}/connect"
        reconnect = f"{user}:/connectors/v1/connections/{{connection_id}}/reconnect"
        delete = f"{user}:/connectors/v1/connections/{{connection_id}}"
        ages = [
            (connect, "old", timedelta(minutes=11), False),
            (connect, "fresh", timedelta(minutes=5), True),
            (reconnect, "old", timedelta(minutes=11), False),
            (reconnect, "fresh", timedelta(minutes=9), True),
            (delete, "old", timedelta(hours=25), False),
            (delete, "fresh", timedelta(hours=23), True),
            (
                delete,
                "ten-minutes",
                timedelta(minutes=11),
                True,
            ),  # a 24 h route is not cut at 10 minutes
        ]
        async with SqlUnitOfWork(env.engine) as uow:
            for scope, key, age, _ in ages:
                await uow.idempotency.begin(scope, key, "h", env.clock.now() - age, 30)
            await uow.commit()
        await run_job(env, "idempotency_gc")
        async with env.engine.connect() as c:
            left = {
                (r.scope, r.key)
                for r in await c.execute(
                    sa.select(tables.idempotency_keys).where(
                        tables.idempotency_keys.c.scope.like(f"{user}:%")
                    )
                )
            }
        assert left == {(scope, key) for scope, key, _, keep in ages if keep}


async def test_the_short_ttl_suffixes_match_the_real_route_templates(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    from connector.connections.domain import ConnStatus as Status

    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        late = await env.add_connection(user, "notion", status=Status.NEEDS_REAUTH)
        headers = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
        a = await env.client.post(
            "/connectors/v1/apps/github/connect",
            headers={**headers, "Idempotency-Key": "c1"},
            json={},
        )
        b = await env.client.post(
            f"/connectors/v1/connections/{late}/reconnect",
            headers={**headers, "Idempotency-Key": "c2"},
            json={},
        )
        assert a.status_code == 200 and b.status_code == 200
        async with env.engine.connect() as c:
            scopes = {
                r.scope
                for r in await c.execute(
                    sa.select(tables.idempotency_keys.c.scope).where(
                        tables.idempotency_keys.c.scope.like(f"{user}:%")
                    )
                )
            }
        assert {next(s for s in SHORT_TTL_SUFFIXES if sc.endswith(s)) for sc in scopes} == set(
            SHORT_TTL_SUFFIXES
        )


# ---------- counts and gauge ----------


async def test_table_counts_job_logs_the_row_counts(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        with structlog.testing.capture_logs() as logs:
            await run_job(env, "table_counts")
        (event,) = [e for e in logs if e["event"] == "table_counts"]
        assert {"connections", "credentials", "jobs", "outbox", "deleted_users"} <= set(event)
        assert all(isinstance(v, int) for k, v in event.items() if k not in ("event", "log_level"))


async def test_the_connections_gauge_counts_by_app_and_status(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "github")
        await env.add_connection(user, "notion", status=ConnStatus.NEEDS_REAUTH)
        gauge = ConnectionGauge(env.container.uow_factory, ["github", "notion"])
        counts = await gauge.refresh()
        async with env.engine.connect() as c:
            expected = {
                (r[0], str(r[1])): int(r[2])
                for r in await c.execute(
                    sa.text("SELECT app_id, status, count(*) FROM connections GROUP BY 1, 2")
                )
            }
        assert counts == expected
        assert CONNECTIONS.labels("github", "active")._value.get() == expected[("github", "active")]
        assert (
            CONNECTIONS.labels("notion", "needs_reauth")._value.get()
            == expected[("notion", "needs_reauth")]
        )
        # a connection that is disconnected moves from one group to the other: the old value is not left stale
        await env.container.disconnect(RequestContext("c", user), await _live(env, user, "github"))
        after = await gauge.refresh()
        assert CONNECTIONS.labels("github", "active")._value.get() == after.get(
            ("github", "active"), 0
        )
        assert after.get(("github", "active"), 0) == expected[("github", "active")] - 1
        assert CONNECTIONS.labels("github", "revoked")._value.get() == after[("github", "revoked")]


async def _live(env: McpEnv, user, app: str):  # type: ignore[no-untyped-def]
    async with SqlUnitOfWork(env.engine) as uow:
        rec = await uow.connections.get_live(user, app)
        assert rec is not None
        return rec.id


# ---------- pending_actions: retention and rekey ----------


async def _put_action(
    engine: AsyncEngine, cipher, status: str, decided_days_ago: int | None, message: str
):  # type: ignore[no-untyped-def]
    from connector.actions.domain import ActionStatus
    from connector.platform.aad import aad_action_args, aad_action_result
    from connector.platform.records import ActionRecord

    user, conn, action = uuid4(), uuid4(), uuid4()
    async with SqlUnitOfWork(engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(conn, user, "github", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.actions.insert(
            ActionRecord(
                action,
                user,
                conn,
                "github__issue_write",
                cipher.encrypt(b'{"title": "t"}', aad_action_args(action, user)),
                "Create an issue",
                ActionStatus(status),
                NOW,
                NOW + timedelta(minutes=10),
                cipher.encrypt(
                    b"created https://github.com/o/r/issues/1", aad_action_result(action, user)
                )
                if status == "done"
                else None,
                None,
                message,
                None,
                NOW - timedelta(days=decided_days_ago) if decided_days_ago is not None else None,
                result_url="https://github.com/o/r/issues/1" if status == "done" else None,
            )  # fmt: skip
        )
        await uow.commit()
    return action, user


async def test_purge_sweep_empties_the_sealed_args_and_results_of_actions_that_ended_over_30_days_ago(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        cipher = env.container.cipher
        old_done, _ = await _put_action(app_engine, cipher, "done", 31, "r-1")
        old_denied, _ = await _put_action(app_engine, cipher, "denied", 45, "r-2")
        recent, _ = await _put_action(app_engine, cipher, "done", 29, "r-3")
        pending, _ = await _put_action(app_engine, cipher, "pending", None, "r-4")
        await run_job(env, "purge_sweep")
        async with SqlUnitOfWork(app_engine) as uow:
            for action in (old_done, old_denied):
                rec = await uow.actions.get(action)
                assert (
                    rec is not None and rec.args.blob == b"" and rec.result is None
                )  # blobs gone ...
                assert rec.summary == "Create an issue" and rec.status.value in (
                    "done",
                    "denied",
                )  # ... the row stays
            kept = await uow.actions.get(recent)
            assert kept is not None and kept.args.blob and kept.result is not None
            waiting = await uow.actions.get(pending)
            assert waiting is not None and waiting.args.blob
        await run_job(env, "purge_sweep")  # nothing more to do, nothing breaks


async def test_rekey_also_moves_the_sealed_args_and_results_of_actions(
    app_engine: AsyncEngine,
) -> None:
    old = AesGcmCipher.from_config(K1)
    rotated = AesGcmCipher.from_config(f"{K2},{K1}")
    only_new = AesGcmCipher.from_config(K2)
    from connector.platform.aad import aad_action_args, aad_action_result

    fresh, user = await _put_action(app_engine, old, "done", 1, "k-1")
    ended, _ = await _put_action(app_engine, old, "denied", 40, "k-2")
    async with SqlUnitOfWork(
        app_engine
    ) as uow:  # the 30-day cleanup leaves empty blobs: nothing to re-encrypt there
        assert await uow.maintenance.clear_action_blobs(NOW - timedelta(days=30), 100000) >= 1
        await uow.commit()
    report = await ReencryptOldKeys(lambda: SqlUnitOfWork(app_engine), rotated, batch=1)()
    assert report.actions >= 1
    async with SqlUnitOfWork(app_engine) as uow:
        rec = await uow.actions.get(fresh)
        assert (
            rec is not None
            and rec.args.key_id == "k2"
            and rec.result is not None
            and rec.result.key_id == "k2"
        )
        assert only_new.decrypt(rec.args, aad_action_args(fresh, user)) == b'{"title": "t"}'
        assert only_new.decrypt(rec.result, aad_action_result(fresh, user)).startswith(
            b"created https://"
        )
        cleared = await uow.actions.get(ended)
        assert cleared is not None and cleared.args.blob == b""  # skipped: nothing left to move
    again = await ReencryptOldKeys(lambda: SqlUnitOfWork(app_engine), rotated)()
    assert again.actions == 0
