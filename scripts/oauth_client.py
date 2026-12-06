"""Manage the OAuth client of a dynamically registered app (Notion). Run on purpose, never from the service.

    uv run python -m scripts.oauth_client list --app notion
    uv run python -m scripts.oauth_client register --app notion

Why a script: an app treats each registered client as the owner of the grants made under it. Registering a new client
does not move existing connections to it (they keep refreshing with the client they were granted under), but it is
never done automatically, because a surprise registration would orphan grants if the old client were thrown away.
`register` asks the app for a new client with every redirect URI from OAUTH_CALLBACK_URL and
OAUTH_EXTRA_REDIRECT_URIS and makes it the app's current client. Connections created from then on use it.
"""

import argparse
import asyncio
import sys

from connector.adapters.oauth.registration import ClientResolver
from connector.platform.settings import get_settings
from connector.platform.wiring import build_container


async def main(command: str, app_id: str) -> int:
    container = build_container(get_settings())
    try:
        app = container.catalog.app(app_id)
        if command == "list":
            async with container.uow_factory() as uow:
                rows = await uow.oauth_clients.list_for_app(app_id)
            if not rows:
                print(f"no OAuth client stored for {app_id}")
            for r in rows:
                flags = ", ".join(
                    f
                    for f in ("current" if r.is_current else "", "BROKEN" if r.broken_at else "")
                    if f
                )
                print(
                    f"{r.client_id}  [{r.source}] {flags}\n    issuer {r.issuer}\n    redirect URIs: {', '.join(r.redirect_uris)}"
                )
            return 0
        resolver = container.clients
        assert isinstance(resolver, ClientResolver)
        rec = await resolver.register(app)
        print(f"registered client {rec.client_id} for {app_id} (now current)")
        print("redirect URIs: " + ", ".join(rec.redirect_uris))
        print("existing connections keep the client they were granted under")
        return 0
    finally:
        await container.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["list", "register"])
    parser.add_argument("--app", required=True)
    args = parser.parse_args()
    sys.exit(asyncio.run(main(args.command, args.app)))
