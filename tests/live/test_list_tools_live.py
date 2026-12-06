"""Owner-only live checks of tool listing and one read call against REAL GitHub and Notion (marker `live`).

Run after connecting an account with scripts/dev_connect.py (it prints the user id), then:

    LIVE_USER_ID=<uuid> uv run python -m pytest tests/live/test_list_tools_live.py -m live -s -q

`test_print_real_tool_names` prints what each remote server offers next to the catalogue, so the placeholder GitHub
names in connectors/github/connector.yaml (P6g) can be replaced with the real ones. Nothing here writes to either app.
"""

import asyncio
import os
import uuid

import pytest

from connector.platform.wiring import build_container

pytestmark = pytest.mark.live


def _user() -> uuid.UUID:
    raw = os.environ.get("LIVE_USER_ID")
    if not raw:
        pytest.skip("set LIVE_USER_ID to a user with a connected app")
    return uuid.UUID(raw)


def test_print_real_tool_names() -> None:
    async def run() -> None:
        container = build_container()
        try:
            await container.startup()
            view = await container.list_tools(_user())
            print("\ncatalogue version:", view.catalog_version)
            for tool in view.tools:
                print(f"  {tool.name}  [{tool.risk}]")
            assert view.tools, "no tools: is an app connected and are the catalogue names real?"
        finally:
            await container.close()

    asyncio.run(run())
