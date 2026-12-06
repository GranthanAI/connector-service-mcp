"""GET /connectors/v1/actions/{id}, POST .../approve and .../deny through the gateway auth, on real Postgres and Valkey."""

import asyncio
import json
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.limits import PlanLimits
from tests.support import infra
from tests.support.containers import GATEWAY_SECRET
from tests.support.mcp_env import McpEnv, mcp_env

PRO = PlanLimits(5, 20)
CARD_FIELDS = {
    "id", "status", "app_id", "app_name", "icon", "tool", "summary", "created_at", "expires_at",
    "decided_at", "error_code", "result_url", "result_excerpt",
}  # fmt: skip


def gw(user: UUID, key: str | None = None) -> dict[str, str]:
    headers = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": str(user)}
    if key:
        headers["Idempotency-Key"] = key
    return headers


async def planned(env: McpEnv, title: str = "Launch plan") -> tuple[UUID, UUID]:
    env.entitlements.limits = PRO
    user = uuid4()
    await env.add_connection(user, "notion")
    await env.tool_names(user)
    env.server.requests_seen.clear()
    r = await env.call(
        user, "notion__create_page", {"title": title}, request_message_id=uuid4().hex
    )
    assert r.status_code == 200, r.text
    return user, UUID(r.json()["action_id"])


async def test_get_shows_the_card_and_never_the_arguments(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env, "Secret roadmap")
        r = await env.client.get(f"/connectors/v1/actions/{action}", headers=gw(user))
        body = r.json()
        assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
        assert set(body) == CARD_FIELDS and body["status"] == "pending"
        assert (
            body["app_id"] == "notion" and body["app_name"] == "Notion" and body["icon"] == "notion"
        )
        assert (
            body["tool"] == "notion__create_page"
            and body["summary"] == 'Create a page "Secret roadmap"'
        )
        assert (
            body["result_url"] is None
            and body["result_excerpt"] is None
            and body["error_code"] is None
        )
        for forbidden in (
            "args",
            "allow_async",
            "arguments",
            "result",
        ):  # result_url / result_excerpt are fine, a raw "result" is not
            assert forbidden not in body, forbidden
        assert "allow_async" not in r.text
        assert "Secret roadmap" not in json.dumps(
            {k: v for k, v in body.items() if k != "summary"}
        )  # only the summary has it
        # the same card for a repeated read; and it needs the gateway secret
        assert (
            await env.client.get(f"/connectors/v1/actions/{action}", headers=gw(user))
        ).json() == body
        assert (await env.client.get(f"/connectors/v1/actions/{action}")).status_code == 401


async def test_an_action_that_is_not_yours_or_does_not_exist_is_the_same_404(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env)
        stranger = uuid4()
        for method, path in (
            ("GET", f"/connectors/v1/actions/{action}"),
            ("POST", f"/connectors/v1/actions/{action}/approve"),
            ("POST", f"/connectors/v1/actions/{action}/deny"),
            ("GET", f"/connectors/v1/actions/{uuid4()}"),
        ):
            r = await env.client.request(method, path, headers=gw(stranger, uuid4().hex))
            assert r.status_code == 404 and r.json()["code"] == "ACTION_NOT_FOUND", (method, path)
        assert env.server.calls == {}  # nothing ran
        assert (await env.client.get(f"/connectors/v1/actions/{action}", headers=gw(user))).json()[
            "status"
        ] == "pending"
        assert (
            await env.client.get("/connectors/v1/actions/not-a-uuid", headers=gw(user))
        ).status_code == 422


async def test_approve_runs_it_and_a_repeat_with_the_same_key_replays_the_answer_without_running_it_again(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env)
        key = uuid4().hex
        first = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user, key)
        )
        assert first.status_code == 200 and first.json()["status"] == "done"
        assert first.json()["result_url"] == "https://app.test/created/launch-plan"
        assert set(first.json()) == CARD_FIELDS
        again = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user, key)
        )
        assert (
            again.status_code == 200
            and again.json() == first.json()
            and again.headers["idempotent-replay"] == "true"
        )
        assert env.server.calls == {"create_page": 1}
        # a new key is a new request: the action is no longer pending
        other = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user, uuid4().hex)
        )
        assert other.status_code == 409 and other.json()["code"] == "ACTION_NOT_PENDING"
        assert env.server.calls == {"create_page": 1}
        # the card now shows the result
        card = (await env.client.get(f"/connectors/v1/actions/{action}", headers=gw(user))).json()
        assert card["status"] == "done" and card["result_excerpt"].startswith("created Launch plan")
        # without an Idempotency-Key the approve is refused
        missing = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user)
        )
        assert missing.status_code == 400 and missing.json()["code"] == "IDEMPOTENCY_KEY_REQUIRED"


async def test_deny_stops_it_and_approve_after_deny_is_refused(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env)
        denied = await env.client.post(
            f"/connectors/v1/actions/{action}/deny", headers=gw(user, uuid4().hex)
        )
        assert (
            denied.status_code == 200
            and denied.json()["status"] == "denied"
            and denied.json()["decided_at"]
        )
        late = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user, uuid4().hex)
        )
        assert late.status_code == 409 and late.json()["code"] == "ACTION_NOT_PENDING"
        assert env.server.calls == {}


async def test_two_approvals_at_once_run_it_exactly_once(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env)
        a, b = await asyncio.gather(
            env.client.post(
                f"/connectors/v1/actions/{action}/approve", headers=gw(user, uuid4().hex)
            ),
            env.client.post(
                f"/connectors/v1/actions/{action}/approve", headers=gw(user, uuid4().hex)
            ),
        )
        assert sorted([a.status_code, b.status_code]) == [200, 409], (a.text, b.text)
        loser = a if a.status_code == 409 else b
        assert loser.json()["code"] in ("ACTION_NOT_PENDING", "LOCK_TIMEOUT", "CONFLICT")
        assert env.server.calls == {"create_page": 1}


async def test_an_expired_action_answers_410_and_the_card_then_shows_expired(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        user, action = await planned(env)
        env.clock.advance(minutes=11)
        r = await env.client.post(
            f"/connectors/v1/actions/{action}/approve", headers=gw(user, uuid4().hex)
        )
        assert r.status_code == 410 and r.json()["code"] == "ACTION_EXPIRED"
        assert (await env.client.get(f"/connectors/v1/actions/{action}", headers=gw(user))).json()[
            "status"
        ] == "expired"
        assert env.server.calls == {}


async def test_the_internal_call_answers_confirmation_required_in_the_documented_shape(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with mcp_env(app_engine, valkey_box) as env:
        env.entitlements.limits = PRO
        user = uuid4()
        await env.add_connection(user, "notion")
        r = await env.call(user, "notion__create_page", {"title": "Plan"}, request_message_id="m-9")
        body = r.json()
        assert r.status_code == 200 and set(body) == {
            "status",
            "action_id",
            "app_id",
            "tool",
            "summary",
            "expires_at",
        }
        assert (
            body["status"] == "confirmation_required" and r.headers["cache-control"] == "no-store"
        )
        assert env.server.calls == {}
