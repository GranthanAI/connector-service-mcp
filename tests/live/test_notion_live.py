"""Owner-only live check against REAL Notion. Skipped by default (marker `live`).

Needs: `make dev` and `make worker` running on the host, billing-service answering (or the user is already allowed a
second connection), and the dev OAuth callback in .env (OAUTH_CALLBACK_URL, plus OAUTH_EXTRA_REDIRECT_URIS for the
gateway URL). Register the OAuth client ONCE first:

    uv run python -m scripts.oauth_client register --app notion

then:

    uv run python -m pytest tests/live/test_notion_live.py -m live -s -q

It prints the authorize URL, waits for you to approve it in a browser, shows the workspace name, forces a refresh
(twice, to prove rotation works), reconnects, disconnects, and reminds you that Notion has no revocation endpoint:
remove GranthanAI under Notion -> Settings -> Connections yourself.
"""

import asyncio
import uuid

import httpx
import pytest

from connector.platform.settings import get_settings
from connector.platform.wiring import build_container

pytestmark = pytest.mark.live
BASE = "http://127.0.0.1:8011/connectors/v1"


def test_connect_notion_refresh_reconnect_disconnect() -> None:
    settings = get_settings()
    secret = settings.GATEWAY_SHARED_SECRET.split(",")[0].strip()
    user = uuid.uuid4()
    headers = {"X-Gateway-Secret": secret, "X-User-Id": str(user)}
    with httpx.Client(timeout=30) as client:
        r = client.post(
            f"{BASE}/apps/notion/connect",
            headers={**headers, "Idempotency-Key": uuid.uuid4().hex},
            json={},
        )
        assert r.status_code == 200, r.text
        print(
            f"\nOpen this URL, approve in Notion, then press Enter here:\n{r.json()['authorize_url']}\n(user id {user})"
        )
        input()
        listed = client.get(f"{BASE}/connections", headers=headers).json()["connections"]
        assert (
            len(listed) == 1 and listed[0]["app_id"] == "notion" and listed[0]["status"] == "active"
        )
        conn_id = uuid.UUID(listed[0]["id"])
        print(f"connected workspace: {listed[0]['account_label']}")

        async def refresh_twice() -> None:
            container = build_container(settings)
            try:
                for n in (1, 2):  # the second proves the rotated refresh token was stored and works
                    async with container.uow_factory() as uow:
                        conn = await uow.connections.get(conn_id)
                    assert conn is not None
                    tokens = await container.token_service.get_fresh_token(conn, force=True)
                    print(f"refresh {n} ok; expires_at={tokens.expires_at}")
            finally:
                await container.close()

        asyncio.run(refresh_twice())

        r = client.post(
            f"{BASE}/connections/{conn_id}/reconnect",
            headers={**headers, "Idempotency-Key": uuid.uuid4().hex},
            json={},
        )
        assert r.status_code == 409  # still active, so reconnect is refused
        assert client.delete(f"{BASE}/connections/{conn_id}", headers=headers).status_code == 204
        assert client.get(f"{BASE}/connections", headers=headers).json()["connections"] == []
        print(
            "disconnected. Notion has no revocation endpoint: remove GranthanAI in Notion -> Settings -> Connections."
        )
