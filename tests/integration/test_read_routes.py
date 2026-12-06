"""The read routes and DELETE /connections/{id} over the throwaway Postgres, a real cipher and the Valkey sandbox."""

import json
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.api.app_factory import create_app
from connector.connections.domain import ConnStatus
from connector.platform.aad import aad_credentials, aad_job_payload
from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.records import ConnectionRecord, CredentialRecord
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.tool_cache import ValkeyToolCache
from tests.fakes.ports import FakeEntitlements, FakeLimitsCache
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.containers import GATEWAY_SECRET, catalog_version, make_container

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CIPHER = AesGcmCipher.from_config("t1:" + "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=")
ACCESS, REFRESH = "gho_ACCESS_TOKEN_VALUE", "ghr_REFRESH_TOKEN_VALUE"
FORBIDDEN_KEYS = re.compile(r"token|secret|key|cipher|blob|credential|password|verifier", re.I)


class Env:
    def __init__(
        self,
        client: httpx.AsyncClient,
        engine: AsyncEngine,
        cache: ValkeyToolCache,
        entitlements: FakeEntitlements,
    ) -> None:
        self.client, self.engine, self.cache, self.entitlements = (
            client,
            engine,
            cache,
            entitlements,
        )

    def headers(self, user: UUID) -> dict[str, str]:
        return {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}

    async def connect(
        self,
        user: UUID,
        app: str,
        status: ConnStatus = ConnStatus.ACTIVE,
        *,
        label: str = "octo",
        age_days: int = 0,
    ) -> UUID:
        conn_id = uuid4()
        created = NOW + timedelta(days=age_days)
        async with SqlUnitOfWork(self.engine) as uow:
            await uow.connections.insert(
                ConnectionRecord(
                    id=conn_id,
                    user_id=user,
                    app_id=app,
                    status=status,
                    catalog_version="v1",
                    created_at=created,
                    account_label=label,
                    needs_reauth_since=NOW if status is ConnStatus.NEEDS_REAUTH else None,
                )  # fmt: skip
            )
            await uow.credentials.upsert(
                CredentialRecord(
                    conn_id,
                    CIPHER.encrypt(ACCESS.encode(), aad_credentials(conn_id, user, "access")),
                    CIPHER.encrypt(REFRESH.encode(), aad_credentials(conn_id, user, "refresh")),
                    NOW + timedelta(hours=1),
                    NOW,
                )
            )
            await uow.commit()
        return conn_id


@pytest.fixture
async def env(app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox) -> AsyncIterator[Env]:
    valkey = make_client(valkey_box.url)
    cache = ValkeyToolCache(valkey, KeyBuilder(valkey_box.namespace))
    entitlements = FakeEntitlements(PlanLimits(5, 20))
    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=FrozenClock(NOW),
        cipher=CIPHER,
        tool_cache=cache,
        entitlements=entitlements,
        limits_cache=FakeLimitsCache(),
    )
    app = create_app(container)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield Env(client, app_engine, cache, entitlements)
    await valkey.aclose()


def keys_of(obj: object) -> set[str]:
    if isinstance(obj, dict):
        return set(obj) | {k for v in obj.values() for k in keys_of(v)}
    if isinstance(obj, list):
        return {k for v in obj for k in keys_of(v)}
    return set()


async def test_apps_with_statuses_and_counts(env: Env) -> None:
    user = uuid4()
    github = await env.connect(user, "github", label="octocat")
    notion = await env.connect(user, "notion", ConnStatus.NEEDS_REAUTH, label="Acme workspace")
    body = (await env.client.get("/connectors/v1/apps", headers=env.headers(user))).json()
    assert (
        body["catalog_version"] == catalog_version()
        and body["connections_used"] == 2
        and body["connections_allowed"] == 5
    )
    apps = {a["app_id"]: a for a in body["apps"]}
    assert apps["github"] == {"app_id": "github", "name": "GitHub", "enabled": True, "status": "active",
                              "connection_id": str(github), "account_label": "octocat", "revoke_at_app": True,
                              "description": "Search your repositories, files and issues.", "icon": "github",
                              "manage_url": "https://github.com/settings/applications"}  # fmt: skip
    assert apps["notion"]["revoke_at_app"] is False  # Notion has no revocation endpoint
    assert apps["notion"]["manage_url"] is None and apps["notion"]["icon"] == "notion"
    assert apps["notion"]["description"] == "Search and read your Notion pages."
    assert apps["notion"]["status"] == "needs_reauth" and apps["notion"]["connection_id"] == str(
        notion
    )

    other = (
        await env.client.get("/connectors/v1/apps", headers=env.headers(uuid4()))
    ).json()  # nobody's connections
    assert other["connections_used"] == 0
    assert {a["app_id"]: a["status"] for a in other["apps"]} == {
        "github": "not_connected",
        "notion": "not_connected",
    }
    assert all(a["connection_id"] is None and a["account_label"] is None for a in other["apps"])


async def test_unlimited_plans_show_null_and_a_billing_outage_is_not_an_error(env: Env) -> None:
    user = uuid4()
    env.entitlements.limits = PlanLimits(-1, -1)
    assert (await env.client.get("/connectors/v1/apps", headers=env.headers(user))).json()[
        "connections_allowed"
    ] is None
    env.entitlements.down = True  # nothing cached or known for this user: listing still works
    other = (await env.client.get("/connectors/v1/apps", headers=env.headers(uuid4()))).json()
    assert other["connections_allowed"] is None and len(other["apps"]) == 2


async def test_a_revoked_connection_shows_as_not_connected(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user, "github")
    assert (
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    ).status_code == 204
    apps = {
        a["app_id"]: a
        for a in (await env.client.get("/connectors/v1/apps", headers=env.headers(user))).json()[
            "apps"
        ]
    }
    assert apps["github"]["status"] == "not_connected"


async def test_connections_list_is_newest_first_live_only_and_has_no_secret_fields(
    env: Env,
) -> None:
    user = uuid4()
    old = await env.connect(user, "github", age_days=0)
    new = await env.connect(user, "notion", age_days=1, label="Acme")
    gone = await env.connect(uuid4(), "github")  # someone else's
    await env.client.delete(f"/connectors/v1/connections/{old}", headers=env.headers(user))
    older = await env.connect(
        user, "github", age_days=-5
    )  # a new live row for the revoked app, but created earlier

    r = await env.client.get("/connectors/v1/connections", headers=env.headers(user))
    assert r.headers["cache-control"] == "no-store"
    body = r.json()
    assert [c["id"] for c in body["connections"]] == [str(new), str(older)]
    assert str(gone) not in r.text and str(old) not in r.text
    first = body["connections"][0]
    assert (
        first["app_name"] == "Notion"
        and first["account_label"] == "Acme"
        and first["status"] == "active"
    )
    all_keys = keys_of(body)
    assert not {k for k in all_keys if FORBIDDEN_KEYS.search(k)}, (
        all_keys
    )  # no token, secret, key_id, blob ...
    assert ACCESS not in r.text and REFRESH not in r.text
    apps_body = (await env.client.get("/connectors/v1/apps", headers=env.headers(user))).json()
    assert not {k for k in keys_of(apps_body) if FORBIDDEN_KEYS.search(k)}


async def test_disconnect_revokes_queues_one_sealed_job_and_emits_one_event(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user, "github")
    gen_before = await env.cache.generation(user)

    r = await env.client.delete(
        f"/connectors/v1/connections/{conn}",
        headers={**env.headers(user), "X-Correlation-ID": "corr-9"},
    )
    assert r.status_code == 204 and r.content == b""

    async with env.engine.connect() as c:
        row = (
            await c.execute(sa.select(tables.connections).where(tables.connections.c.id == conn))
        ).one()
        assert row.status == "revoked" and row.revoked_at == NOW
        assert (
            await c.execute(
                sa.select(tables.credentials).where(tables.credentials.c.connection_id == conn)
            )
        ).first() is None
        jobs = (
            await c.execute(
                sa.select(tables.jobs).where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
            )
        ).all()
        events = (
            await c.execute(
                sa.select(tables.connection_events).where(
                    tables.connection_events.c.connection_id == conn
                )
            )
        ).all()
        outbox = [
            o for o in (await c.execute(sa.select(tables.outbox).where(tables.outbox.c.key == str(user)))).all()
            if json.loads(o.payload)["connection_id"] == str(conn)
        ]  # fmt: skip
    assert (
        len(jobs) == 1
        and jobs[0].kind == "revoke"
        and jobs[0].max_attempts == 6
        and jobs[0].status == "queued"
    )
    assert jobs[0].payload == {"connection_id": str(conn), "user_id": str(user), "app_id": "github"}
    assert ACCESS not in json.dumps(jobs[0].payload)
    sealed = bytes(jobs[0].payload_sealed)
    assert ACCESS.encode() not in sealed and REFRESH.encode() not in sealed  # still encrypted
    from connector.platform.records import Sealed

    plain = json.loads(
        CIPHER.decrypt(
            Sealed(jobs[0].payload_key_id, sealed), aad_job_payload("revoke", f"revoke:{conn}")
        )
    )
    assert plain["access_token"] == ACCESS and plain["refresh_token"] == REFRESH
    assert [e.kind for e in events] == ["revoked"] and events[0].details == {
        "reason": "user",
        "actor": "user",
    }
    assert events[0].correlation_id == "corr-9" and events[0].user_id == user
    assert len(outbox) == 1 and outbox[0].topic == "connector.disconnected"
    body = json.loads(outbox[0].payload)
    assert (
        body["reason"] == "user"
        and body["app_id"] == "github"
        and body["event_type"] == "connector.disconnected"
    )
    assert await env.cache.generation(user) == gen_before + 1


async def test_a_second_delete_is_204_and_changes_nothing(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user, "github")
    await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    gen = await env.cache.generation(user)

    async def counts() -> tuple[int, int, int]:
        async with env.engine.connect() as c:
            jobs = (
                await c.execute(
                    sa.select(sa.func.count()).where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
                )
            ).scalar_one()
            ev = (
                await c.execute(
                    sa.select(sa.func.count()).where(
                        tables.connection_events.c.connection_id == conn
                    )
                )
            ).scalar_one()
            ob = (
                await c.execute(sa.select(sa.func.count()).where(tables.outbox.c.key == str(user)))
            ).scalar_one()
        return jobs, ev, ob

    before = await counts()
    again = await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    assert again.status_code == 204
    assert await counts() == before == (1, 1, 1)
    assert await env.cache.generation(user) == gen  # no bump either


async def test_another_users_or_an_unknown_id_is_404_not_connected(env: Env) -> None:
    owner, intruder = uuid4(), uuid4()
    conn = await env.connect(owner, "github")
    for target in (conn, uuid4()):
        r = await env.client.delete(
            f"/connectors/v1/connections/{target}", headers=env.headers(intruder)
        )
        assert r.status_code == 404 and r.json()["code"] == "NOT_CONNECTED"
    r = await env.client.delete(
        "/connectors/v1/connections/not-a-uuid", headers=env.headers(intruder)
    )
    assert r.status_code == 422
    async with env.engine.connect() as c:  # the owner's connection is untouched
        row = (
            await c.execute(sa.select(tables.connections).where(tables.connections.c.id == conn))
        ).one()
        assert row.status == "active"
        assert (
            await c.execute(
                sa.select(tables.credentials).where(tables.credentials.c.connection_id == conn)
            )
        ).first() is not None


async def test_a_needs_reauth_connection_can_be_disconnected(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user, "notion", ConnStatus.NEEDS_REAUTH)
    assert (
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    ).status_code == 204
    async with env.engine.connect() as c:
        row = (
            await c.execute(sa.select(tables.connections).where(tables.connections.c.id == conn))
        ).one()
        assert row.status == "revoked" and row.needs_reauth_since is None and row.revoked_at == NOW


async def test_a_connection_whose_credentials_cannot_be_read_can_still_be_disconnected(
    env: Env, app_engine: AsyncEngine
) -> None:
    user = uuid4()
    conn = await env.connect(user, "github")
    async with SqlUnitOfWork(
        app_engine
    ) as uow:  # the stored tokens no longer decrypt (for example a lost key)
        rec = await uow.credentials.get(conn)
        assert rec is not None
        from connector.platform.records import Sealed

        await uow.credentials.upsert(
            CredentialRecord(conn, Sealed(rec.key_id, b"\x00" * 40), None, None, NOW)
        )
        await uow.commit()
    assert (
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    ).status_code == 204
    async with env.engine.connect() as c:
        assert (
            await c.execute(
                sa.select(tables.connections.c.status).where(tables.connections.c.id == conn)
            )
        ).scalar_one() == "revoked"
        assert (
            await c.execute(
                sa.select(tables.jobs).where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
            )
        ).first() is None


async def test_responses_never_contain_tokens_even_in_errors(env: Env) -> None:
    user = uuid4()
    await env.connect(user, "github")
    for path in ("/connectors/v1/apps", "/connectors/v1/connections"):
        assert ACCESS not in (await env.client.get(path, headers=env.headers(user))).text


async def test_disconnecting_an_app_without_a_revocation_endpoint_queues_no_job(env: Env) -> None:
    user = uuid4()
    conn = await env.connect(user, "notion")
    listed = (await env.client.get("/connectors/v1/connections", headers=env.headers(user))).json()[
        "connections"
    ]
    assert listed[0]["revoke_at_app"] is False
    assert (
        await env.client.delete(f"/connectors/v1/connections/{conn}", headers=env.headers(user))
    ).status_code == 204
    async with env.engine.connect() as c:
        assert (
            await c.execute(
                sa.select(tables.jobs).where(tables.jobs.c.dedupe_key == f"revoke:{conn}")
            )
        ).first() is None
        assert (
            await c.execute(
                sa.select(tables.credentials).where(tables.credentials.c.connection_id == conn)
            )
        ).first() is None
        row = (
            await c.execute(sa.select(tables.connections).where(tables.connections.c.id == conn))
        ).one()
    assert (
        row.status == "revoked"
    )  # the tokens are gone; the user is told to remove GranthanAI in Notion
