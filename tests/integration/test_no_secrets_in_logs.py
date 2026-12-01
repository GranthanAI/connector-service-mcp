"""Across list, call, failure and refresh paths, no log line (structlog events or stdlib records) contains a token,
the call's arguments or the app's answer."""

import logging
from uuid import uuid4

import structlog
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.fakes.fake_mcp_server import HttpFailure
from tests.support import infra
from tests.support.mcp_env import mcp_env

SECRETS = ["good-token", "stale-token", "RT-0", "RT-1", "SECRET-QUERY-9137", "found 3 results"]


async def test_nothing_secret_reaches_the_logs(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox, caplog
) -> None:  # type: ignore[no-untyped-def]
    caplog.set_level(
        logging.INFO
    )  # library DEBUG logs are silenced by observability in the service
    async with mcp_env(app_engine, valkey_box) as env:
        with structlog.testing.capture_logs() as events:
            user = uuid4()
            await env.add_connection(user, "notion", token="stale-token")
            await env.tool_names(user)  # 401 on the stale token, forced refresh, list
            ok = await env.call(user, "notion__search", {"query": "SECRET-QUERY-9137"})
            assert ok.status_code == 200
            env.server.fail_next = [HttpFailure(401), HttpFailure(401)]
            await env.call(user, "notion__search", {"query": "SECRET-QUERY-9137"})
            env.server.always_status = HttpFailure(500)
            await env.call(user, "notion__fetch", {"id": "SECRET-QUERY-9137"})
            await env.call(user, "notion__search", {"query": 5})  # bad arguments
    text = repr(events) + "\n".join(r.getMessage() for r in caplog.records)
    for secret in SECRETS:
        assert secret not in text, secret
