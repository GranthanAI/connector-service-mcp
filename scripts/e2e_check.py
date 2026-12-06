"""End-to-end check through the real gateway (owner runs it). Every step prints PASS, FAIL or SKIP with the reason.

    uv run python -m scripts.e2e_check --jwt <access token> [--app notion] [--base http://127.0.0.1:8080/api/v1]
        [--prompt "..."] [--conversation-id <uuid>] [--skip-chat] [--no-disconnect]

What it does, in order: list apps, start a connect and print the authorize URL, wait for you to approve in the browser,
list connections, send one chat message that should use the connected app's tool (through conversation-service),
look in connector-service's `tool_calls` for a row from that chat, and disconnect.

Needs, besides this service and a worker: billing (Prompt B1), the gateway route (Prompt G), llm-service with
ENABLE_CONNECTORS=true (Prompt L1) and the real tool names (P6g). A missing prerequisite is reported by name and the
script stops. The token is only sent as a header: it is never printed, stored or logged.
"""

import argparse
import asyncio
import base64
import json
import sys
import time
import uuid
from typing import Any

import httpx
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from connector.platform.settings import get_settings

FAILED = False


def report(status: str, step: str, detail: str = "") -> None:
    global FAILED
    if status == "FAIL":
        FAILED = True
    print(f"[{status}] {step}" + (f": {detail}" if detail else ""))


def problem(r: httpx.Response) -> str:
    try:
        body = r.json()
        return f"HTTP {r.status_code} {body.get('code') or body.get('detail') or ''}".strip()
    except ValueError:
        return f"HTTP {r.status_code}"


def user_id_of(jwt: str) -> str | None:
    """The `sub` of the token, read without verifying it (only to find our own audit rows)."""
    try:
        payload = jwt.split(".")[1]
        data = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        return str(uuid.UUID(str(data.get("sub") or data.get("user_id"))))
    except Exception:
        return None


async def find_tool_calls(
    user: str, since: float, message_ids: list[str], timeout_s: float
) -> list[Any]:
    engine = create_async_engine(get_settings().DATABASE_URL)
    started = time.monotonic()
    try:
        while time.monotonic() - started < timeout_s:
            async with engine.connect() as c:
                rows = (
                    await c.execute(
                        sa.text(
                            "SELECT tool, status, request_message_id, at FROM tool_calls "
                            "WHERE (request_message_id = ANY(:ids) OR (user_id = :u AND at >= to_timestamp(:since))) "
                            "ORDER BY at DESC LIMIT 10"
                        ),
                        {"ids": message_ids, "u": uuid.UUID(user), "since": since},
                    )
                ).all()
            if rows:
                return list(rows)
            await asyncio.sleep(3)
    finally:
        await engine.dispose()
    return []


def run(args: argparse.Namespace) -> int:
    base = args.base.rstrip("/")
    headers = {"Authorization": f"Bearer {args.jwt}"}
    user = user_id_of(args.jwt)
    started = time.time()
    with httpx.Client(timeout=30, headers=headers) as http:
        # 0. is the gateway route there at all?
        try:
            r = http.get(f"{base}/connectors/apps")
        except httpx.HTTPError as exc:
            report(
                "FAIL",
                "gateway reachable",
                f"{type(exc).__name__}: is the gateway running on {base}?",
            )
            return 1
        if r.status_code == 404:
            report(
                "FAIL",
                "gateway route /connectors",
                "404: api-gateway has no connectors route yet (Prompt G)",
            )
            return 1
        if r.status_code in (401, 403):
            report("FAIL", "gateway auth", f"{problem(r)}: the JWT was refused (expired?)")
            return 1

        # 1. list apps
        if r.status_code != 200:
            report("FAIL", "list apps", problem(r))
            return 1
        apps = r.json()
        by_id = {a["app_id"]: a for a in apps["apps"]}
        if args.app not in by_id:
            report("FAIL", "list apps", f"{args.app} is not in the catalogue ({sorted(by_id)})")
            return 1
        report(
            "PASS",
            "list apps",
            f"catalogue {apps['catalog_version']}; "
            + ", ".join(f"{k}={v['status']}" for k, v in by_id.items()),
        )
        if not apps.get("limits_known", True):
            report(
                "SKIP",
                "billing limits",
                "unknown: billing-service did not answer (Prompt B1 / is it running?)",
            )
        app = by_id[args.app]
        if not app["enabled"]:
            report(
                "FAIL",
                "app enabled",
                f"{args.app} is not enabled (client id/secret or registration missing)",
            )
            return 1

        # 2. connect
        connection_id = app.get("connection_id")
        if app["status"] == "active" and connection_id:
            report("SKIP", "connect", f"{args.app} is already connected")
        else:
            r = http.post(
                f"{base}/connectors/apps/{args.app}/connect",
                headers={"Idempotency-Key": uuid.uuid4().hex},
                json={"return_to": "/settings/connectors"},
            )
            if r.status_code != 200:
                report("FAIL", "start connect", problem(r))
                return 1
            report("PASS", "start connect")
            print(
                f"\n  Open this URL, approve, then come back and press Enter:\n  {r.json()['authorize_url']}\n"
            )
            input("  Press Enter when the browser says you are connected... ")
            r = http.get(f"{base}/connectors/connections")
            conns = (
                [c for c in r.json().get("connections", []) if c["app_id"] == args.app]
                if r.status_code == 200
                else []
            )
            if not conns:
                report(
                    "FAIL",
                    "list connections",
                    f"no {args.app} connection after approving ({problem(r)})",
                )
                return 1
            connection_id = conns[0]["id"]
        r = http.get(f"{base}/connectors/connections")
        found = (
            [c for c in r.json()["connections"] if c["id"] == connection_id]
            if r.status_code == 200
            else []
        )
        if not found or found[0]["status"] != "active":
            report("FAIL", "list connections", f"connection not active: {found or problem(r)}")
            return 1
        report("PASS", "list connections", f"{args.app} active as {found[0].get('account_label')}")

        # 3. one chat message that should use the tool
        if args.skip_chat:
            report("SKIP", "chat", "--skip-chat")
        else:
            conversation = args.conversation_id
            if not conversation:
                r = http.post(f"{base}/conversations", json={"title": "connector e2e check"})
                if r.status_code not in (200, 201):
                    report("FAIL", "create conversation", problem(r))
                    return 1
                conversation = r.json().get("conversation_id") or r.json().get("id")
            r = http.post(
                f"{base}/conversations/{conversation}/messages",
                headers={"X-Idempotency-Key": uuid.uuid4().hex},
                json={"content": args.prompt, "mode": "smart"},
            )
            if r.status_code not in (200, 201, 202):
                report("FAIL", "send chat message", problem(r))
                return 1
            message_id = str(r.json().get("message_id"))
            report(
                "PASS",
                "send chat message",
                f"message {message_id}; waiting for the tool call (up to {args.wait}s)",
            )
            if not user:
                report("SKIP", "tool_calls row", "could not read the user id from the JWT")
            else:
                rows = asyncio.run(find_tool_calls(user, started, [message_id], args.wait))
                if rows:
                    exact = any(row.request_message_id == message_id for row in rows)
                    report(
                        "PASS",
                        "tool_calls row",
                        (
                            "request_message_id matches"
                            if exact
                            else "a row from this chat (request id differs from the user message id)"
                        )
                        + f"; latest: {rows[0].tool} -> {rows[0].status}",
                    )
                else:
                    report(
                        "FAIL",
                        "tool_calls row",
                        "none: the answer did not use the app. Check llm-service (ENABLE_CONNECTORS, Prompt L1), the tool names (P6g) and "
                        "that the question is about the app's own data",
                    )

        # 4. disconnect
        if args.no_disconnect:
            report("SKIP", "disconnect", "--no-disconnect")
        else:
            r = http.delete(f"{base}/connectors/connections/{connection_id}")
            report(
                "PASS" if r.status_code == 204 else "FAIL",
                "disconnect",
                "" if r.status_code == 204 else problem(r),
            )
    return 1 if FAILED else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--jwt", required=True, help="an access token for the test user (never stored)"
    )
    parser.add_argument("--base", default="http://127.0.0.1:8080/api/v1")
    parser.add_argument("--app", default="notion")
    parser.add_argument(
        "--prompt",
        default="Search my Notion for my most recent notes and tell me what they are about.",
    )
    parser.add_argument("--conversation-id", default=None)
    parser.add_argument(
        "--wait", type=float, default=90.0, help="seconds to wait for the tool call"
    )
    parser.add_argument("--skip-chat", action="store_true")
    parser.add_argument("--no-disconnect", action="store_true")
    return run(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
