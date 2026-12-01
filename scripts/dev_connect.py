"""Manual testing helper: drive a running connector-service as the gateway would.

    uv run python -m scripts.dev_connect --user <uuid>                    # prints the GitHub authorize URL
    uv run python -m scripts.dev_connect --user <uuid> --app github --list
    uv run python -m scripts.dev_connect --user <uuid> --disconnect <connection-id>

Open the printed URL in a browser and approve; the browser lands on FRONTEND_URL/settings/connectors?connected=github
(a 404 page from the frontend is fine: the query string is what matters). Uses the first GATEWAY_SHARED_SECRET from
your .env. Prints no tokens: the service never returns any.
"""

import argparse
import json
import sys
import uuid

import httpx

from connector.settings import get_settings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--user", required=True, help="the user id (uuid) to act as")
    parser.add_argument("--app", default="github")
    parser.add_argument(
        "--base", default="http://127.0.0.1:8011", help="where connector-service listens"
    )
    parser.add_argument("--list", action="store_true", help="print GET /connections")
    parser.add_argument("--disconnect", metavar="CONNECTION_ID")
    args = parser.parse_args()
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
