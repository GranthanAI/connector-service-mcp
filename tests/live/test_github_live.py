"""Owner-only live check against REAL GitHub. Skipped by default (marker `live`).

Needs: `make dev` and `make worker` running, CONNECTOR_GITHUB_CLIENT_ID/SECRET from the "GranthanAI Connector (dev)" OAuth app in
.env, OAUTH_CALLBACK_URL=http://127.0.0.1:8011/connectors/v1/oauth/callback, billing-service accepting our token.

    uv run python -m pytest tests/live/test_github_live.py -m live -s -q

It prints the authorize URL, waits for you to approve it in a browser, checks the connection, disconnects, and then
checks that the revoke job finished. Afterwards confirm in GitHub -> Settings -> Applications that the grant is gone.
"""

import time
import uuid

import httpx
import pytest

from connector.platform.settings import get_settings

pytestmark = pytest.mark.live
BASE = "http://127.0.0.1:8011/connectors/v1"


def test_connect_github_then_disconnect() -> None:
    settings = get_settings()
    secret = settings.GATEWAY_SHARED_SECRET.split(",")[0].strip()
    user = uuid.uuid4()
    headers = {"X-Gateway-Secret": secret, "X-User-Id": str(user)}
    with httpx.Client(timeout=20) as client:
        r = client.post(
            f"{BASE}/apps/github/connect",
            headers={**headers, "Idempotency-Key": uuid.uuid4().hex},
            json={},
        )
        assert r.status_code == 200, r.text
        print(
            f"\nOpen this URL, approve on GitHub, then press Enter here:\n{r.json()['authorize_url']}\n(user id {user})"
        )
        input()
        listed = client.get(f"{BASE}/connections", headers=headers).json()["connections"]
        assert (
            len(listed) == 1 and listed[0]["app_id"] == "github" and listed[0]["status"] == "active"
        )
        print(f"connected as GitHub user: {listed[0]['account_label']}")
        assert (
            client.delete(f"{BASE}/connections/{listed[0]['id']}", headers=headers).status_code
            == 204
        )
        time.sleep(5)  # the worker revokes at GitHub within a few seconds
        assert client.get(f"{BASE}/connections", headers=headers).json()["connections"] == []
        print("disconnected; check GitHub -> Settings -> Applications: the grant should be gone")
