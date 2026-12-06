"""Manual testing helper: drive a running connector-service as the gateway would.

    uv run python -m scripts.dev_connect --user <uuid>                    # prints the GitHub authorize URL
    uv run python -m scripts.dev_connect --user <uuid> --app github --list
    uv run python -m scripts.dev_connect --user <uuid> --disconnect <connection-id>
    uv run python -m scripts.dev_connect --user <uuid> --refresh <connection-id>   # force a token refresh now
    uv run python -m scripts.dev_connect --user <uuid> --reconnect <connection-id> # print a reconnect URL

Open the printed URL in a browser and approve; the browser lands on FRONTEND_URL/settings/connectors?connected=github
(a 404 page from the frontend is fine: the query string is what matters). Uses the first GATEWAY_SHARED_SECRET from
your .env. Prints no tokens: the service never returns any.
"""

import argparse
import asyncio
import json
import sys
import uuid

import httpx

from connector.platform.settings import get_settings


async def force_refresh(conn_id: uuid.UUID) -> int:
    """get_fresh_token(force=True) for one connection, then show when its credentials were last written (no tokens)."""
    from connector.platform.wiring import build_container

    container = build_container(get_settings())
    try:
        async with container.uow_factory() as uow:
            conn = await uow.connections.get(conn_id)
            before = await uow.credentials.get(conn_id)
        if conn is None or before is None:
            print("no such connection (or no credentials)")
            return 1
        tokens = await container.token_service.get_fresh_token(conn, force=True)
        async with container.uow_factory() as uow:
            after = await uow.credentials.get(conn_id)
        assert after is not None
        print(f"refreshed. credentials.updated_at: {before.updated_at} -> {after.updated_at}")
        print(
            f"access token expires_at: {tokens.expires_at}; refresh token present: {tokens.refresh_token is not None}"
        )
        return 0
    finally:
        await container.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--user", required=True, help="the user id (uuid) to act as")
    parser.add_argument("--app", default="github")
    parser.add_argument(
        "--base", default="http://127.0.0.1:8011", help="where connector-service listens"
    )
    parser.add_argument("--list", action="store_true", help="print GET /connections")
    parser.add_argument("--disconnect", metavar="CONNECTION_ID")
    parser.add_argument("--reconnect", metavar="CONNECTION_ID")
    parser.add_argument(
        "--refresh",
        metavar="CONNECTION_ID",
        help="force a refresh in this process (needs the same .env)",
    )
    args = parser.parse_args()
    if args.refresh:
        return asyncio.run(force_refresh(uuid.UUID(args.refresh)))
    secret = next(
        (s.strip() for s in get_settings().GATEWAY_SHARED_SECRET.split(",") if s.strip()), ""
    )
    headers = {"X-Gateway-Secret": secret, "X-User-Id": str(uuid.UUID(args.user))}
    base = f"{args.base.rstrip('/')}/connectors/v1"
    with httpx.Client(timeout=15) as client:
        if args.list:
            r = client.get(f"{base}/connections", headers=headers)
            print(json.dumps(r.json(), indent=2))
            return 0 if r.is_success else 1
        if args.reconnect:
            r = client.post(
                f"{base}/connections/{args.reconnect}/reconnect",
                headers={**headers, "Idempotency-Key": uuid.uuid4().hex},
                json={},
            )
            print(
                r.json().get("authorize_url")
                if r.is_success
                else f"reconnect failed: {r.status_code} {r.text}"
            )
            return 0 if r.is_success else 1
        if args.disconnect:
            r = client.delete(f"{base}/connections/{args.disconnect}", headers=headers)
            print(f"DELETE -> {r.status_code}")
            return 0 if r.status_code == 204 else 1
        r = client.post(
            f"{base}/apps/{args.app}/connect",
            headers={**headers, "Idempotency-Key": uuid.uuid4().hex},
            json={},
        )
        if not r.is_success:
            print(
                f"connect failed: {r.status_code} {r.json().get('code')}: {r.json().get('detail')}"
            )
            return 1
        print(r.json()["authorize_url"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
