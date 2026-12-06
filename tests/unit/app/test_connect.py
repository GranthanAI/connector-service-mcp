"""StartConnect and CompleteConnect with fakes only: every branch, no network."""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import pytest

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.loader import load_catalog
from connector.oauth.domain.oauth import OAuthState, PkcePair
from connector.oauth.use_cases.connect import (
    CompleteConnect,
    ConnectDeps,
    StartConnect,
    StartReconnect,
)
from connector.platform.aad import aad_credentials, aad_job_payload
from connector.platform.context import RequestContext
from connector.platform.errors import (
    AlreadyConnected,
    AppNotSupported,
    AppUnavailable,
    ConnectorLimit,
    NotConnected,
    OAuthDenied,
    OAuthExchangeFailed,
    OAuthStateInvalid,
    RateLimited,
)
from connector.platform.limits import PlanLimits
from connector.platform.plan_gate import PlanGate
from connector.platform.records import ConnectionRecord, OAuthStatePayload
from connector.platform.uuid7 import SequentialIds
from tests.fakes.ports import (
    FakeAccountInfo,
    FakeCipher,
    FakeClients,
    FakeDeletedUserCache,
    FakeDiscovery,
    FakeEntitlements,
    FakeLimitsCache,
    FakeMetrics,
    FakeOAuthStateStore,
    FakeRateLimiter,
    FakeState,
    FakeTokenEndpoint,
    FakeToolCache,
    make_uow_factory,
)
from tests.support.clock import FrozenClock
from tests.support.containers import ROOT

NOW = datetime(2026, 12, 1, 9, tzinfo=UTC)
CALLBACK = "https://api.granthan.example/connectors/oauth/callback"


class World:
    def __init__(
        self,
        limits: PlanLimits | None = None,
        configured: bool = True,
        disabled: frozenset[str] = frozenset(),
    ) -> None:
        limits = limits or PlanLimits(1, 0)
        self.catalog = load_catalog(ROOT / "connectors", disabled)
        self.state = FakeState()
        self.clock = FrozenClock(NOW)
        self.states = FakeOAuthStateStore(self.clock)
        self.ent = FakeEntitlements(limits)
        self.tokens = FakeTokenEndpoint()
        self.metrics = FakeMetrics()
        self.rate = FakeRateLimiter()
        self.cipher = FakeCipher()
        self.cache = FakeToolCache()
        uow = make_uow_factory(self.state)
        self.uow = uow
        deps = ConnectDeps(
            self.catalog, uow, PlanGate(self.ent, FakeLimitsCache()), FakeClients(configured), FakeDiscovery(),
            self.states, self.clock, SequentialIds(5000), self.metrics,
            DeletedUsers(uow, FakeDeletedUserCache()),
        )  # type: ignore[arg-type]  # fmt: skip
        self.start = StartConnect(deps, rate_limiter=self.rate, callback_url=CALLBACK)
        self.restart = StartReconnect(deps, rate_limiter=self.rate, callback_url=CALLBACK)
        self.complete = CompleteConnect(
            deps,
            token_endpoint=self.tokens,
            account_info=FakeAccountInfo(),
            cipher=self.cipher,
            tool_cache=self.cache,
        )

    def ctx(self, user: UUID) -> RequestContext:
        return RequestContext(correlation_id="c1", user_id=user)

    async def begin(self, user: UUID, **kw: object) -> tuple[str, str]:
        """(raw state, authorize url): a started sign-in."""
        url = (await self.start(self.ctx(user), "github", **kw)).url  # type: ignore[arg-type]
        return parse_qs(urlsplit(url).query)["state"][0], url

    async def seed_state(self, user: UUID, **over: object) -> str:
        state = OAuthState.new()
        payload = OAuthStatePayload(
            **{
                "user_id": user,
                "app_id": "github",
                "verifier": PkcePair.new().verifier,
                "return_to": None,
                "connection_id": None,
                "created_at": NOW,
            }
            | over  # type: ignore[arg-type]
        )
        await self.states.put(state.digest, payload, 600)
        return state.raw

    async def add_connection(
        self, user: UUID, app: str, status: ConnStatus = ConnStatus.ACTIVE
    ) -> None:
        async with self.uow() as uow:
            await uow.connections.insert(ConnectionRecord(uuid4(), user, app, status, "v1", NOW))
            await uow.commit()


# --- StartConnect ---


async def test_start_builds_the_authorize_url_and_stores_the_state() -> None:
    w, user = World(), uuid4()
    raw, url = await w.begin(user, return_to="/settings/connectors/github")
    parts = urlsplit(url)
    q = {k: v[0] for k, v in parse_qs(parts.query).items()}
    assert (
        f"{parts.scheme}://{parts.netloc}{parts.path}" == "https://github.com/login/oauth/authorize"
    )
    assert (
        q["client_id"] == "fake-client-id"
        and q["redirect_uri"] == CALLBACK
        and q["response_type"] == "code"
    )
    assert (
        q["scope"] == "read:user repo"
        and q["code_challenge_method"] == "S256"
        and "resource" not in q
    )
    payload = await w.states.take(OAuthState.digest_of(raw))
    assert (
        payload is not None
        and payload.user_id == user
        and payload.app_id == "github"
        and payload.connection_id is None
    )
    assert payload.return_to == "/settings/connectors/github"
    assert (
        PkcePair.challenge_for(payload.verifier) == q["code_challenge"]
    )  # the stored verifier matches the challenge
    assert ("github", "started") in w.metrics.oauth_events


async def test_start_ignores_a_return_to_outside_the_allowed_paths() -> None:
    w, user = World(), uuid4()
    raw, _ = await w.begin(user, return_to="https://evil.example.com")
    payload = await w.states.take(OAuthState.digest_of(raw))
    assert payload is not None and payload.return_to == "/settings/connectors"


@pytest.mark.parametrize("kind", ["unknown", "disabled", "not_configured"])
async def test_start_refuses_apps_that_cannot_be_used(kind: str) -> None:
    w = World(
        configured=kind != "not_configured",
        disabled=frozenset({"github"}) if kind == "disabled" else frozenset(),
    )
    with pytest.raises(AppNotSupported):
        await w.start(w.ctx(uuid4()), "nope" if kind == "unknown" else "github")
    assert w.ent.calls == 0  # refused before asking billing


async def test_start_is_rate_limited_per_user() -> None:
    w, user = World(), uuid4()
    w.rate = FakeRateLimiter({"connect_user": 0})
    w.start._rate_limiter = w.rate  # type: ignore[assignment]
    with pytest.raises(RateLimited) as err:
        await w.start(w.ctx(user), "github")
    assert err.value.extra["retry_after"] == 1.0 and w.ent.calls == 0


async def test_start_without_known_limits_is_refused() -> None:
    w = World()
    w.ent.down = True
    with pytest.raises(AppUnavailable):
        await w.start(w.ctx(uuid4()), "github")


async def test_start_refuses_a_second_connection_and_a_full_plan() -> None:
    w, user = World(PlanLimits(1, 0)), uuid4()
    await w.add_connection(user, "github")
    with pytest.raises(AlreadyConnected):
        await w.start(w.ctx(user), "github")
    other = uuid4()
    await w.add_connection(other, "notion")
    with pytest.raises(ConnectorLimit):
        await w.start(w.ctx(other), "github")
    assert w.states._items == {}  # no state was stored by the refused starts


async def test_a_revoked_connection_does_not_count_towards_the_limit() -> None:
    w, user = World(PlanLimits(1, 0)), uuid4()
    await w.add_connection(user, "github", ConnStatus.REVOKED)
    await w.begin(user)


async def test_start_needs_a_user() -> None:
    w = World()
    with pytest.raises(AppNotSupported):
        await w.start(RequestContext(correlation_id="c"), "github")


# --- CompleteConnect ---


async def test_complete_stores_everything_in_one_go() -> None:
    w, user = World(), uuid4()
    raw, _ = await w.begin(user, return_to="/settings/connectors/github")
    result = await w.complete(w.ctx(user), raw, "the-code", None)
    assert result.app_id == "github" and result.return_to == "/settings/connectors/github"
    s = w.state
    (conn,) = s.connections.values()
    assert (
        conn.id == result.connection_id
        and conn.status is ConnStatus.ACTIVE
        and conn.account_label == "octocat"
    )
    assert (
        conn.account_ref == "583231"
        and conn.scopes == "read:user,repo"
        and conn.catalog_version == w.catalog.version
    )
    cred = s.credentials[conn.id]
    assert (
        w.cipher.decrypt(cred.access_token, aad_credentials(conn.id, user, "access"))
        == b"gho_FAKE_ACCESS"
    )
    assert cred.refresh_token is None and cred.expires_at is None
    assert [e.kind for e in s.events] == ["connected"] and s.events[0].correlation_id == "c1"
    assert (
        len(s.outbox) == 1
        and s.outbox[0][1].topic == "connector.connected"
        and b'"reconnect":false' in s.outbox[0][1].payload
    )
    assert await w.cache.generation(user) == 1 and s.jobs == {}
    assert (
        w.tokens.exchanges[0]["code"] == "the-code" and len(w.tokens.exchanges[0]["verifier"]) >= 43
    )
    assert ("github", "connected") in w.metrics.oauth_events


async def test_the_state_is_taken_before_anything_else() -> None:
    w, user = World(), uuid4()
    raw, _ = await w.begin(user)
    await w.complete(w.ctx(user), raw, "code", None)
    exchanges = len(w.tokens.exchanges)
    for bad in (raw, "never-issued", "", None):
        with pytest.raises(OAuthStateInvalid):
            await w.complete(w.ctx(user), bad, "code", None)
    assert len(w.tokens.exchanges) == exchanges and len(w.state.connections) == 1


async def test_an_expired_state_fails_even_if_the_store_still_has_it() -> None:
    w, user = World(), uuid4()
    raw = await w.seed_state(user, created_at=NOW - timedelta(minutes=11))
    with pytest.raises(OAuthStateInvalid):
        await w.complete(w.ctx(user), raw, "code", None)
    assert w.tokens.exchanges == []


async def test_denial_and_other_app_errors() -> None:
    w, user = World(), uuid4()
    with pytest.raises(OAuthDenied):
        await w.complete(w.ctx(user), await w.seed_state(user), None, "access_denied")
    with pytest.raises(OAuthExchangeFailed):
        await w.complete(w.ctx(user), await w.seed_state(user), None, "server_error")
    with pytest.raises(OAuthExchangeFailed):
        await w.complete(w.ctx(user), await w.seed_state(user), None, None)  # no code at all
    assert w.tokens.exchanges == [] and w.state.connections == {}
    assert ("github", "oauth_denied") in w.metrics.oauth_events


async def test_an_exchange_failure_stores_nothing() -> None:
    w, user = World(), uuid4()
    w.tokens.fail = OAuthExchangeFailed("refused")
    with pytest.raises(OAuthExchangeFailed):
        await w.complete(w.ctx(user), await w.seed_state(user), "code", None)
    s = w.state
    assert s.connections == {} and s.credentials == {} and s.jobs == {} and s.outbox == []


async def test_a_full_plan_at_completion_keeps_nothing_and_queues_the_new_tokens_for_revocation() -> (
    None
):
    w, user = World(PlanLimits(1, 0)), uuid4()
    raw = await w.seed_state(user)
    await w.add_connection(user, "notion")  # filled up after the sign-in started
    with pytest.raises(ConnectorLimit):
        await w.complete(w.ctx(user), raw, "code", None)
    s = w.state
    assert (
        [c.app_id for c in s.connections.values()] == ["notion"]
        and s.credentials == {}
        and s.outbox == []
    )
    (job,) = s.jobs.values()
    assert (
        job.kind == "revoke"
        and job.payload["connection_id"] is None
        and job.payload["app_id"] == "github"
    )
    plain = w.cipher.decrypt(job.payload_sealed, aad_job_payload("revoke", job.dedupe_key))  # type: ignore[arg-type]
    assert b"gho_FAKE_ACCESS" in plain


async def test_an_existing_connection_at_completion_is_already_connected_and_the_new_tokens_are_queued() -> (
    None
):
    w, user = World(PlanLimits(5, 0)), uuid4()
    raw = await w.seed_state(user)
    await w.add_connection(user, "github")
    with pytest.raises(AlreadyConnected):
        await w.complete(w.ctx(user), raw, "code", None)
    assert len(w.state.connections) == 1 and len(w.state.jobs) == 1 and w.state.credentials == {}
    assert await w.cache.generation(user) == 0  # nothing changed for the user, so no cache bump


async def test_the_state_cannot_be_used_for_another_users_connection() -> None:
    w, owner, other = World(PlanLimits(5, 0)), uuid4(), uuid4()
    raw = await w.seed_state(owner)
    result = await w.complete(
        w.ctx(other), raw, "code", None
    )  # the callback carries no user: the STATE decides
    (conn,) = w.state.connections.values()
    assert conn.user_id == owner and result.connection_id == conn.id


# --- reconnect ---


async def _needs_reauth(w: World, user: UUID, app: str = "github") -> UUID:
    await w.add_connection(user, app, ConnStatus.NEEDS_REAUTH)
    return next(c.id for c in w.state.connections.values() if c.user_id == user and c.app_id == app)


async def test_start_reconnect_stores_the_connection_id_in_the_state() -> None:
    w, user = World(), uuid4()
    conn = await _needs_reauth(w, user)
    url = (await w.restart(w.ctx(user), conn, "/settings/connectors/github")).url
    payload = await w.states.take(OAuthState.digest_of(parse_qs(urlsplit(url).query)["state"][0]))
    assert payload is not None and payload.connection_id == conn and payload.user_id == user
    assert ("github", "reconnect_started") in w.metrics.oauth_events
    assert w.ent.calls == 0  # an existing connection is not counted against the plan again


async def test_start_reconnect_refusals() -> None:
    w, user = World(), uuid4()
    active = uuid4()
    async with w.uow() as uow:
        await uow.connections.insert(
            ConnectionRecord(active, user, "github", ConnStatus.ACTIVE, "v1", NOW)
        )
        await uow.connections.insert(
            ConnectionRecord(uuid4(), user, "notion", ConnStatus.REVOKED, "v1", NOW, revoked_at=NOW)
        )
        await uow.commit()
    revoked = next(c.id for c in w.state.connections.values() if c.status is ConnStatus.REVOKED)
    other = await _needs_reauth(w, uuid4())
    with pytest.raises(AlreadyConnected):
        await w.restart(w.ctx(user), active)
    for target in (revoked, other, uuid4()):
        with pytest.raises(NotConnected):
            await w.restart(w.ctx(user), target)
    with pytest.raises(NotConnected):
        await w.restart(RequestContext(correlation_id="c"), active)
    w.rate = FakeRateLimiter({"connect_user": 0})
    w.restart._rate_limiter = w.rate  # type: ignore[assignment]
    mine = await _needs_reauth(w, uuid4())
    with pytest.raises(RateLimited):
        await w.restart(
            w.ctx(next(c.user_id for c in w.state.connections.values() if c.id == mine)), mine
        )


async def test_complete_reconnect_updates_the_same_row() -> None:
    w, user = World(), uuid4()
    conn = await _needs_reauth(w, user)
    raw = await w.seed_state(user, connection_id=conn, return_to="/settings/connectors/github")
    w.clock.advance(minutes=1)
    result = await w.complete(w.ctx(user), raw, "code", None)
    assert result.connection_id == conn and result.return_to == "/settings/connectors/github"
    s = w.state
    row = s.connections[conn]
    assert (
        len(s.connections) == 1
        and row.status is ConnStatus.ACTIVE
        and row.needs_reauth_since is None
    )
    assert row.oauth_client_id == "fake-client-id" and row.first_authorized_at == w.clock.now()
    assert row.account_label == "octocat" and row.scopes == "read:user,repo"
    assert (
        w.cipher.decrypt(s.credentials[conn].access_token, aad_credentials(conn, user, "access"))
        == b"gho_FAKE_ACCESS"
    )
    assert [e.kind for e in s.events] == ["reconnected"]
    assert len(s.outbox) == 1 and b'"reconnect":true' in s.outbox[0][1].payload
    assert await w.cache.generation(user) == 1 and s.jobs == {}


async def test_complete_reconnect_for_a_connection_that_changed_keeps_nothing_and_queues_the_tokens() -> (
    None
):
    w, user = World(), uuid4()
    conn = await _needs_reauth(w, user)
    raw = await w.seed_state(user, connection_id=conn)
    async with w.uow() as uow:  # disconnected while the browser was at the app
        await uow.connections.update_status(conn, ConnStatus.REVOKED, NOW)
        await uow.commit()
    with pytest.raises(NotConnected):
        await w.complete(w.ctx(user), raw, "code", None)
    assert w.state.credentials == {} and len(w.state.jobs) == 1 and w.state.outbox == []

    active_raw = await w.seed_state(user, connection_id=(await _active(w, user)))
    with pytest.raises(AlreadyConnected):
        await w.complete(w.ctx(user), active_raw, "code", None)

    stranger_conn = await _needs_reauth(w, uuid4())
    stolen = await w.seed_state(
        user, connection_id=stranger_conn
    )  # a state naming someone else's connection
    with pytest.raises(NotConnected):
        await w.complete(w.ctx(user), stolen, "code", None)
    assert w.state.connections[stranger_conn].status is ConnStatus.NEEDS_REAUTH


async def _active(w: World, user: UUID) -> UUID:
    await w.add_connection(user, "github")
    return next(
        c.id
        for c in w.state.connections.values()
        if c.user_id == user and c.status is ConnStatus.ACTIVE
    )
