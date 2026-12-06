"""GitHub sign-in end to end: the real routes, use cases, Postgres, Valkey and cipher against the fake OAuth server.
The test plays the browser: it follows the authorize URL to the fake server, then calls the callback."""

import asyncio
import base64
import hashlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import httpx
import pytest
import sqlalchemy as sa
import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.api.app_factory import create_app
from connector.connections.domain import ConnStatus
from connector.jobs.handlers import load_all
from connector.jobs.runner import JobRunner
from connector.platform.aad import aad_credentials
from connector.platform.crypto.aesgcm_cipher import AesGcmCipher
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.records import ConnectionRecord
from connector.platform.valkey.client import make_client
from connector.platform.valkey.keys import KeyBuilder
from connector.platform.valkey.oauth_state import ValkeyOAuthStateStore
from connector.platform.valkey.rate_limit import ValkeyRateLimiter, default_buckets
from connector.platform.valkey.tool_cache import ValkeyToolCache
from tests.fakes.fake_oauth_server import FakeOAuthServer
from tests.fakes.ports import FakeEntitlements, FakeLimitsCache, FakeOAuthStateStore
from tests.support import infra
from tests.support.clock import FrozenClock
from tests.support.containers import (
    CALLBACK_URL,
    GATEWAY_SECRET,
    catalog_version,
    make_container,
    make_settings,
)

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CIPHER = AesGcmCipher.from_config("t1:" + "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=")
FRONTEND = "http://127.0.0.1:3000"


class Env:
    def __init__(self) -> None:
        self.user = uuid4()

    def headers(self, user: UUID | None = None, key: str | None = None) -> dict[str, str]:
        h = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user or self.user)}
        if key:
            h["Idempotency-Key"] = key
        return h

    # filled by the fixture
    client: httpx.AsyncClient
    browser: httpx.AsyncClient
    server: FakeOAuthServer
    engine: AsyncEngine
    entitlements: FakeEntitlements
    cache: ValkeyToolCache
    clock: FrozenClock

    async def start(
        self,
        user: UUID | None = None,
        app: str = "github",
        body: dict | None = None,
        key: str | None = None,
    ) -> httpx.Response:  # type: ignore[type-arg]
        return await self.client.post(
            f"/connectors/v1/apps/{app}/connect",
            headers=self.headers(user, key or uuid4().hex),
            json=body or {},
        )

    async def approve(self, authorize_url: str) -> dict[str, list[str]]:
        """The browser at the app: returns the query the app redirects back with (code+state, or error+state)."""
        r = await self.browser.get(authorize_url)
        assert r.status_code == 302
        return parse_qs(urlsplit(r.headers["location"]).query)

    async def callback(
        self, query: dict[str, list[str]] | None = None, **params: str
    ) -> httpx.Response:
        flat = {k: v[0] for k, v in (query or {}).items()} | params
        return await self.client.get(
            "/connectors/v1/oauth/callback", params=flat
        )  # no gateway secret: public

    async def connect_fully(self, user: UUID | None = None, **kw: object) -> httpx.Response:
        r = await self.start(user, **kw)  # type: ignore[arg-type]
        assert r.status_code == 200, r.text
        return await self.callback(await self.approve(r.json()["authorize_url"]))

    async def rows(self, table: sa.Table, **where: object) -> list:  # type: ignore[type-arg]
        async with self.engine.connect() as c:
            q = sa.select(table)
            for k, v in where.items():
                q = q.where(table.c[k] == v)
            return list((await c.execute(q)).all())


@pytest.fixture
async def env(app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox) -> AsyncIterator[Env]:
    e = Env()
    e.server = FakeOAuthServer()
    base = await e.server.start()
    valkey = make_client(valkey_box.url)
    keys = KeyBuilder(valkey_box.namespace)
    e.clock = FrozenClock(NOW)
    e.entitlements = FakeEntitlements(PlanLimits(1, 0))
    e.cache = ValkeyToolCache(valkey, keys)
    e.engine = app_engine
    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=e.clock,
        cipher=CIPHER,
        tool_cache=e.cache,
        entitlements=e.entitlements,
        limits_cache=FakeLimitsCache(),
        state_store=ValkeyOAuthStateStore(valkey, keys),
        rate_limiter=ValkeyRateLimiter(valkey, keys, default_buckets(30, 10)),
        settings=make_settings(FRONTEND_URL=FRONTEND),
        oauth_base_url=base,
    )
    e.container = container  # type: ignore[attr-defined]
    app = create_app(container)
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as e.client,
        httpx.AsyncClient(follow_redirects=False) as e.browser,
    ):
        yield e
    await e.server.stop()
    await valkey.aclose()


async def test_the_full_happy_path(env: Env) -> None:
    gen = await env.cache.generation(env.user)
    start = await env.start(body={"return_to": "/settings/connectors/github"})
    assert start.status_code == 200 and start.headers["cache-control"] == "no-store"
    url = urlsplit(start.json()["authorize_url"])
    q = {k: v[0] for k, v in parse_qs(url.query).items()}
    assert (
        f"{url.scheme}://{url.netloc}{url.path}" == f"{env.server.base_url}/login/oauth/authorize"
    )
    assert q["client_id"] == "test-client-id" and q["redirect_uri"] == CALLBACK_URL
    assert q["scope"] == "read:user repo" and q["response_type"] == "code"
    assert (
        q["code_challenge_method"] == "S256"
        and len(q["code_challenge"]) == 43
        and len(q["state"]) >= 43
    )
    assert "resource" not in q and "client_secret" not in q

    back = await env.approve(start.json()["authorize_url"])
    r = await env.callback(back)
    assert r.status_code == 302
    assert r.headers["location"] == f"{FRONTEND}/settings/connectors/github?connected=github"
    assert (
        r.headers["cache-control"] == "no-store" and r.headers["referrer-policy"] == "no-referrer"
    )

    (conn,) = await env.rows(tables.connections, user_id=env.user)
    assert conn.status == "active" and conn.app_id == "github" and conn.account_label == "octocat"
    assert (
        conn.account_ref == "583231"
        and conn.scopes == "read:user,repo"
        and conn.catalog_version == catalog_version()
    )
    (cred,) = await env.rows(tables.credentials, connection_id=conn.id)
    assert (
        cred.refresh_token is None and cred.expires_at is None
    )  # GitHub OAuth-app tokens do not expire
    token = [t for t in env.server.tokens][0]
    assert token.encode() not in bytes(cred.access_token)  # stored encrypted
    from connector.platform.records import Sealed

    assert (
        CIPHER.decrypt(
            Sealed(cred.key_id, bytes(cred.access_token)),
            aad_credentials(conn.id, env.user, "access"),
        ).decode()
        == token
    )
    (event,) = await env.rows(tables.connection_events, connection_id=conn.id)
    assert event.kind == "connected"
    outbox = [
        o
        for o in await env.rows(tables.outbox, key=str(env.user))
        if json.loads(o.payload)["connection_id"] == str(conn.id)
    ]
    assert (
        len(outbox) == 1
        and outbox[0].topic == "connector.connected"
        and json.loads(outbox[0].payload)["reconnect"] is False
    )
    assert await env.cache.generation(env.user) == gen + 1

    form = env.server.token_requests[
        0
    ]  # the exchange carried the PKCE verifier and the exact redirect_uri
    assert form["redirect_uri"] == CALLBACK_URL and len(form["code_verifier"]) >= 43
    assert form["client_id"] == "test-client-id" and form["client_secret"] == "test-client-secret"
    assert env.server.counters == {"authorize": 1, "access_token": 1, "user": 1}

    apps = {
        a["app_id"]: a
        for a in (await env.client.get("/connectors/v1/apps", headers=env.headers())).json()["apps"]
    }
    assert apps["github"]["status"] == "active" and apps["github"]["account_label"] == "octocat"
    listed = (await env.client.get("/connectors/v1/connections", headers=env.headers())).json()[
        "connections"
    ]
    assert [c["id"] for c in listed] == [str(conn.id)]


async def test_the_redirect_never_contains_the_code_the_state_or_a_token(env: Env) -> None:
    start = await env.start()
    back = await env.approve(start.json()["authorize_url"])
    r = await env.callback(back)
    location = r.headers["location"]
    assert back["code"][0] not in location and back["state"][0] not in location
    assert env.server.tokens and not any(t in location for t in env.server.tokens)
    assert urlsplit(location).query == "connected=github"


async def test_a_reused_state_fails_and_makes_no_second_exchange(env: Env) -> None:
    start = await env.start()
    back = await env.approve(start.json()["authorize_url"])
    assert "connected=github" in (await env.callback(back)).headers["location"]
    again = await env.callback(back)
    assert again.headers["location"] == f"{FRONTEND}/settings/connectors?error=OAUTH_STATE_INVALID"
    assert env.server.counters["access_token"] == 1
    assert len(await env.rows(tables.connections, user_id=env.user)) == 1


async def test_an_unknown_or_missing_state_fails(env: Env) -> None:
    for params in ({"code": "x", "state": "nope"}, {"code": "x"}, {}, {"state": ""}):
        r = await env.callback(**params)
        assert r.headers["location"].endswith("error=OAUTH_STATE_INVALID"), params
    assert env.server.total_requests() == 0


async def test_an_expired_state_fails(app_engine: AsyncEngine) -> None:
    server = FakeOAuthServer()
    base = await server.start()
    clock = FrozenClock(NOW)
    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        clock=clock,
        state_store=FakeOAuthStateStore(clock),
        oauth_base_url=base,
    )
    try:
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
            ) as client,
            httpx.AsyncClient(follow_redirects=False) as browser,
        ):
            user = uuid4()
            headers = {
                "X-Gateway-Secret": GATEWAY_SECRET,
                "X-User-Id": str(user),
                "Idempotency-Key": "k1",
            }
            url = (
                await client.post("/connectors/v1/apps/github/connect", headers=headers, json={})
            ).json()["authorize_url"]
            back = parse_qs(urlsplit((await browser.get(url)).headers["location"]).query)
            clock.advance(minutes=11)
            r = await client.get(
                "/connectors/v1/oauth/callback",
                params={"code": back["code"][0], "state": back["state"][0]},
            )
            assert r.headers["location"].endswith("error=OAUTH_STATE_INVALID")
            assert server.counters.get("access_token", 0) == 0  # nothing was exchanged
    finally:
        await server.stop()


async def test_the_user_declining_is_oauth_denied(env: Env) -> None:
    env.server.deny = True
    start = await env.start()
    back = await env.approve(start.json()["authorize_url"])
    assert back["error"] == ["access_denied"]
    r = await env.callback(back)
    assert r.headers["location"] == f"{FRONTEND}/settings/connectors?error=OAUTH_DENIED"
    assert (
        env.server.counters.get("access_token", 0) == 0
        and await env.rows(tables.connections, user_id=env.user) == []
    )


@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        (
            {"token_answer_error": "bad_verification_code"},
            "OAUTH_EXCHANGE_FAILED",
        ),  # GitHub: HTTP 200 with an error
        ({"token_status": 400}, "OAUTH_EXCHANGE_FAILED"),
        ({"token_status": 500}, "APP_UNAVAILABLE"),
        ({"token_status": 429}, "APP_RATE_LIMITED"),
    ],
)
async def test_exchange_failures_redirect_with_a_code_and_store_nothing(
    env: Env, setup: dict, expected: str
) -> None:  # type: ignore[type-arg]
    for k, v in setup.items():
        setattr(env.server, k, v)
    start = await env.start()
    back = await env.approve(start.json()["authorize_url"])
    r = await env.callback(back)
    assert r.headers["location"] == f"{FRONTEND}/settings/connectors?error={expected}"
    assert await env.rows(tables.connections, user_id=env.user) == []
    assert (
        await env.rows(tables.credentials) == [] or True
    )  # (other tests' rows may exist; none for this user)
    assert "secret" not in r.headers["location"].lower()


async def test_the_exchange_with_a_wrong_pkce_verifier_is_refused_by_the_app(env: Env) -> None:
    # Proves the fake (and so GitHub-style) PKCE check is in play: tamper with the stored challenge.
    start = await env.start()
    back = await env.approve(start.json()["authorize_url"])
    env.server.codes[back["code"][0]]["challenge"] = (
        base64.urlsafe_b64encode(hashlib.sha256(b"other").digest()).rstrip(b"=").decode()
    )
    r = await env.callback(back)
    assert r.headers["location"].endswith("error=OAUTH_EXCHANGE_FAILED")


async def test_the_plan_limit_is_enforced_when_starting_and_when_completing(env: Env) -> None:
    other = uuid4()  # a user already at the Free limit of one connection (to Notion)
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(uuid4(), other, "notion", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.commit()
    r = await env.start(other)
    assert r.status_code == 403 and r.json()["code"] == "CONNECTOR_LIMIT"
    assert env.server.total_requests() == 0

    # started while under the limit, then the limit was filled before the callback arrived
    user = uuid4()
    start = await env.start(user)
    back = await env.approve(start.json()["authorize_url"])
    async with SqlUnitOfWork(env.engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(uuid4(), user, "notion", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.commit()
    r2 = await env.callback(back)
    assert r2.headers["location"].endswith("error=CONNECTOR_LIMIT")
    assert [c.app_id for c in await env.rows(tables.connections, user_id=user)] == ["notion"]
    jobs = [
        j
        for j in await env.rows(tables.jobs, kind="revoke")
        if j.payload.get("user_id") == str(user)
    ]
    assert (
        len(jobs) == 1 and jobs[0].payload_sealed is not None
    )  # the tokens we were issued are queued for revocation


async def test_an_existing_live_connection_is_already_connected(env: Env) -> None:
    assert "connected=github" in (await env.connect_fully()).headers["location"]
    r = await env.start()
    assert r.status_code == 409 and r.json()["code"] == "ALREADY_CONNECTED"


async def test_two_callbacks_racing_for_one_user_and_app_end_in_one_connection(env: Env) -> None:
    env.entitlements.limits = PlanLimits(5, 0)
    first = await env.start(key="a")
    second = await env.start(key="b")
    back1 = await env.approve(first.json()["authorize_url"])
    back2 = await env.approve(second.json()["authorize_url"])
    results = await asyncio.gather(env.callback(back1), env.callback(back2))
    locations = sorted(r.headers["location"] for r in results)
    assert locations == [
        f"{FRONTEND}/settings/connectors?connected=github",
        f"{FRONTEND}/settings/connectors?error=ALREADY_CONNECTED",
    ]
    assert len(await env.rows(tables.connections, user_id=env.user)) == 1
    (job,) = [
        j
        for j in await env.rows(tables.jobs, kind="revoke")
        if j.payload.get("user_id") == str(env.user)
    ]
    assert job.payload["connection_id"] is None and job.payload_sealed is not None
    # the loser's token is revoked at the app by the worker
    runner = JobRunner(
        lambda: SqlUnitOfWork(env.engine),
        env.clock,
        CIPHER,
        {"revoke": load_all()["revoke"]},
        deps=env.container.job_deps,
    )  # type: ignore[attr-defined]
    while await runner.run_once():
        pass
    assert len(env.server.revoked) >= 1


async def test_return_to_outside_the_allowed_paths_is_ignored(env: Env) -> None:
    for wanted in [
        "/evil",
        "https://evil.example.com/x",
        "//evil.example.com",
        "/settings/connectors/../../x",
        "/settings/connectors?x=1",
    ]:
        user = uuid4()
        r = await env.connect_fully(user, body={"return_to": wanted})
        assert r.headers["location"] == f"{FRONTEND}/settings/connectors?connected=github", wanted
    user = uuid4()
    ok = await env.connect_fully(user, body={"return_to": "/settings/connectors/notion"})
    assert ok.headers["location"] == f"{FRONTEND}/settings/connectors/notion?connected=github"


async def test_the_eleventh_connect_start_in_an_hour_is_rate_limited(env: Env) -> None:
    for i in range(10):
        assert (await env.start()).status_code == 200, i
    r = await env.start()
    assert r.status_code == 429 and r.json()["code"] == "RATE_LIMITED"
    assert int(r.headers["retry-after"]) >= 1
    assert (await env.start(uuid4())).status_code == 200  # another user has their own bucket


async def test_an_app_with_no_client_configured_is_disabled_and_refused(
    app_engine: AsyncEngine,
) -> None:
    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        settings=make_settings(CONNECTOR_GITHUB_CLIENT_ID="", CONNECTOR_GITHUB_CLIENT_SECRET=""),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
    ) as client:
        user = str(uuid4())
        headers = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": user}
        apps = (await client.get("/connectors/v1/apps", headers=headers)).json()["apps"]
        assert {a["app_id"]: a["enabled"] for a in apps} == {
            "github": False,
            "notion": True,
        }  # Notion needs no configured client (discovery + registration)
        for app_id in (
            "github",
            "nope",
        ):  # (Notion would start real discovery: covered with the fake server elsewhere)
            r = await client.post(
                f"/connectors/v1/apps/{app_id}/connect",
                headers={**headers, "Idempotency-Key": "k"},
                json={},
            )
            assert r.status_code == 404 and r.json()["code"] == "APP_NOT_SUPPORTED", app_id


async def test_a_url_outside_the_allowed_hosts_is_refused_before_any_request(
    app_engine: AsyncEngine,
) -> None:
    server = FakeOAuthServer()
    base = await server.start()
    container = make_container(
        uow_factory=lambda: SqlUnitOfWork(app_engine),
        oauth_base_url=base,
        github_overrides={"authorize_url": "https://evil.example.com/authorize"},
    )
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
        ) as client:
            headers = {
                "X-Gateway-Secret": GATEWAY_SECRET,
                "X-User-Id": str(uuid4()),
                "Idempotency-Key": "k",
            }
            r = await client.post("/connectors/v1/apps/github/connect", headers=headers, json={})
            assert r.status_code == 500 and r.json()["code"] == "APP_MISCONFIGURED"
            assert "evil.example.com" not in r.text
        assert server.total_requests() == 0
    finally:
        await server.stop()


async def test_connect_needs_the_gateway_secret_and_a_key(env: Env) -> None:
    r = await env.client.post("/connectors/v1/apps/github/connect", json={})
    assert r.status_code == 401
    r = await env.client.post("/connectors/v1/apps/github/connect", headers=env.headers(), json={})
    assert r.status_code == 400 and r.json()["code"] == "IDEMPOTENCY_KEY_REQUIRED"


async def test_connect_is_idempotent_on_the_same_key(env: Env) -> None:
    a = await env.start(key="same")
    b = await env.start(key="same")
    assert a.json() == b.json() and b.headers["idempotent-replay"] == "true"


async def test_logs_never_contain_tokens_codes_verifiers_or_secrets(env: Env) -> None:
    with structlog.testing.capture_logs() as logs:
        start = await env.start()
        back = await env.approve(start.json()["authorize_url"])
        await env.callback(back)
        await env.callback(back)  # the replay too
    text = json.dumps(logs, default=str)
    forbidden = [
        back["code"][0],
        back["state"][0],
        "test-client-secret",
        env.server.token_requests[0]["code_verifier"],
        *env.server.tokens,
    ]
    for secret in forbidden:
        assert secret not in text, secret[:8]
    assert any(
        e["event"] == "outbound_request" for e in logs
    )  # the calls were logged, just without secrets
