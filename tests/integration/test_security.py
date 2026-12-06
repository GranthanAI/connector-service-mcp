"""The security pass (P10d): SSRF through discovery, redirects, someone else's state, action ids, header injection, and what
an error response may contain."""

import shutil
import tempfile
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.connectors.auth_kinds import DiscoveryOAuth
from connector.connectors.loader import load_catalog
from connector.platform.db import tables
from connector.platform.errors import CatalogError, ConnectorError
from connector.platform.http.outbound import OutboundHttp
from connector.platform.limits import PlanLimits
from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.containers import GATEWAY_SECRET, LLM_TOKEN, ROOT
from tests.support.mcp_env import McpEnv, mcp_env
from tests.support.notion_env import notion_env

REAL = ROOT / "connectors"
SECRET_ARG = "SECRET-ARG-VALUE-7431"


# ---------- SSRF through discovery ----------


@pytest.mark.parametrize(
    "bad",
    [
        "https://169.254.169.254/latest/meta-data",  # cloud metadata
        "https://127.0.0.1/token",
        "https://localhost/token",
        "https://[::1]/token",
        "http://api.notion.com/token",  # not https
        "https://evil.example/token",  # not one of the app's hosts
        "https://api.notion.com.evil.example/token",  # a look-alike
        "https://user@api.notion.com/token",
        "https://api.notion.com:8443/token",
    ],
)
def test_a_discovery_document_pointing_anywhere_but_the_apps_own_hosts_is_refused_before_any_request(
    bad: str,
) -> None:
    app = load_catalog(REAL).app("notion")
    discovery = DiscoveryOAuth(OutboundHttp(1.0))  # production behaviour: no loopback http
    good = "https://api.notion.com/ok"
    for field in (
        "authorization_endpoint",
        "token_endpoint",
        "registration_endpoint",
        "revocation_endpoint",
    ):
        meta = {"authorization_endpoint": good, "token_endpoint": good, field: bad}
        with pytest.raises(ConnectorError):
            discovery._parse(app, "https://api.notion.com", meta)  # noqa: SLF001  (every endpoint is checked as it is read)
    with pytest.raises(ConnectorError):
        OutboundHttp(1.0).check(
            app, bad
        )  # the issuer and every URL in a response go through the same check


# ---------- redirects ----------


async def test_a_redirect_from_the_apps_server_is_never_followed(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        env.server.fail_next = [
            HttpFailure(302, {"Location": "https://169.254.169.254/latest/meta-data"})
        ] * 4
        r = await env.list_tools(user)
        assert r.status_code == 200 and r.json()["tools"] == []  # the app counts as unavailable
        assert (
            len(env.server.requests_seen) <= 4
        )  # nothing else was asked: the Location was not requested


# ---------- someone else's state, someone else's action ----------


async def test_a_callback_can_only_connect_the_user_who_started_the_sign_in(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        alice, mallory = uuid4(), uuid4()
        started = await env.start(alice)
        assert started.status_code == 200
        query = await env.approve(started.json()["authorize_url"])
        # Mallory delivers Alice's state: the callback is public and ignores who is asking, and any user or app named in the query
        r = await env.client.get(
            "/connectors/v1/oauth/callback",
            params={
                **{k: v[0] for k, v in query.items()},
                "user_id": str(mallory),
                "app_id": "github",
                "app": "github",
            },
            headers=env.headers(mallory),
        )
        assert "connected=notion" in r.headers["location"]
        assert (
            len(
                await env.rows(
                    __import__(
                        "connector.platform.db.tables", fromlist=["connections"]
                    ).connections,
                    user_id=alice,
                )
            )
            == 1
        )
        assert (
            await env.rows(
                tables.connections,
                user_id=mallory,
            )
            == []
        )
        rows = await env.rows(
            tables.connections,
            user_id=alice,
        )
        assert rows[0].app_id == "notion"  # the app of the state, whatever the query says
        # and the state is spent: delivering it again connects nobody
        again = await env.client.get(
            "/connectors/v1/oauth/callback", params={k: v[0] for k, v in query.items()}
        )
        assert "error=OAUTH_STATE_INVALID" in again.headers["location"]


async def test_another_users_action_id_is_the_same_404_on_get_approve_and_deny(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        env.entitlements.limits = PlanLimits(5, 20)
        owner, other = uuid4(), uuid4()
        await env.add_connection(owner, "notion")
        await env.tool_names(owner)
        action = (
            await env.call(owner, "notion__create_page", {"title": "x"}, request_message_id="m")
        ).json()["action_id"]
        gw = {
            "X-Gateway-Secret": GATEWAY_SECRET,
            "X-User-Id": str(other),
            "Idempotency-Key": uuid4().hex,
        }
        for method, path in (("GET", f"/connectors/v1/actions/{action}"), ("POST", f"/connectors/v1/actions/{action}/approve"),
                             ("POST", f"/connectors/v1/actions/{action}/deny"), ("GET", f"/connectors/v1/actions/{uuid4()}")):  # fmt: skip
            r = await env.client.request(
                method, path, headers={**gw, "Idempotency-Key": uuid4().hex}
            )
            assert r.status_code == 404 and r.json()["code"] == "ACTION_NOT_FOUND", (method, path)
            assert (
                "x" not in r.json().get("detail", "no") or r.json()["detail"] == "no such action"
            )  # nothing about the action
        assert env.server.calls == {}


# ---------- header injection ----------


def _catalog_with(tmp_path: Path, mutate) -> Path:  # type: ignore[no-untyped-def]
    root = Path(tempfile.mkdtemp(dir=tmp_path)) / "connectors"
    shutil.copytree(REAL, root, ignore=shutil.ignore_patterns("_template"))
    path = root / "github" / "connector.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    mutate(doc)
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return root


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d["mcp"]["headers"].update({"X-MCP-Tools": "a\r\nX-Evil: 1"}),
        lambda d: d["mcp"]["write_headers"].update({"X-MCP-Tools": "a\nX-Evil: 1"}),
        lambda d: d["mcp"]["headers"].update({"X-MCP-Tools": "a\x00b"}),
        lambda d: d["mcp"]["headers"].update({"X-MCP-Foo\r\nX-Evil": "1"}),
        lambda d: d["mcp"]["write_headers"].update(
            {"Authorization": "Bearer x"}
        ),  # not an X-MCP-* header at all
        lambda d: d["mcp"]["headers"].update({"Host": "evil.example"}),
        lambda d: d["account"]["headers"].update({"X-Evil": "1\r\nX-Other: 2"}),
        lambda d: d["revoke"]["headers"].update({"X-Evil\r\nX-Other": "2"}),
    ],
)
def test_header_injection_in_a_connector_is_refused_at_load(tmp_path: Path, mutate) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(CatalogError):
        load_catalog(_catalog_with(tmp_path, mutate))


# ---------- what an error may contain ----------


async def test_error_responses_never_carry_arguments_tokens_or_result_text(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        await env.add_connection(user, "notion")
        await env.tool_names(user)
        env.entitlements.limits = PlanLimits(5, 20)
        bodies = [
            await env.call(user, "notion__fetch", {"id": 123, "extra": SECRET_ARG}),  # wrong type: INVALID_ARGS
            await env.call(user, "notion__fetch", {"nope": SECRET_ARG}),  # missing required
            await env.call(user, "notion__nope", {"q": SECRET_ARG}),  # unknown tool
            await env.call(user, "other__search", {"q": SECRET_ARG}),
            await env.call(user, "notion__explode", {}),  # the app's own error text is short, never a token
            await env.call(uuid4(), "notion__search", {"query": SECRET_ARG}),  # not connected
            await env.client.post("/internal/v1/tools/call", headers={"Authorization": f"Bearer {LLM_TOKEN}"}, json={"user_id": "nope", "tool": SECRET_ARG}),
            await env.client.post("/internal/v1/tools/call", json={"user_id": str(user), "tool": "x", "args": {"q": SECRET_ARG}}),  # no token
        ]  # fmt: skip
        for r in bodies:
            assert r.status_code >= 400, r.text
            assert r.headers["content-type"].startswith("application/problem+json"), r.text
            for forbidden in (SECRET_ARG, "good-token", LLM_TOKEN, GATEWAY_SECRET, "Bearer "):
                assert forbidden not in r.text, (forbidden, r.text)


async def test_the_internal_routes_refuse_the_gateway_secret_without_a_bearer(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user = uuid4()
        gateway_only = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
        for path in ("/internal/v1/tools/list", "/internal/v1/tools/call"):
            r = await env.client.post(
                path, headers=gateway_only, json={"user_id": str(user), "tool": "x"}
            )
            assert r.status_code == 401, path
        assert (
            await env.client.get(f"/internal/v1/users/{user}/summary", headers=gateway_only)
        ).status_code == 401


def _unused(_: McpEnv) -> None:  # keep the import used by type checkers
    return None
