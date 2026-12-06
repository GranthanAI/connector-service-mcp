"""The service under test, in its own process (started by loadtest/run.py): the real use cases, routes, Postgres, Valkey and
audit batch writer, with the app catalogue pointing at the fake MCP server, served by uvicorn over real HTTP.

Reads its settings from environment variables set by the parent. Prints `PORT=<n>` when ready. On a line `stop` on stdin it
stops serving, flushes the audit writer and prints `DROPPED=<audit rows dropped>`.
"""

import asyncio
import os
import socket
import sys

import uvicorn
from sqlalchemy.ext.asyncio import create_async_engine
from tests.support import infra
from tests.support.mcp_env import mcp_env

from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.limits import PlanLimits
from connector.platform.observability import AUDIT_DROPPED
from connector.tools.adapters.audit.batch_writer import AuditBatchWriter


async def main() -> None:
    engine = create_async_engine(os.environ["LT_DB_URL"], pool_size=30, max_overflow=20)
    box = infra.ValkeySandbox(os.environ["LT_VALKEY_URL"], os.environ["LT_VALKEY_NS"])
    writer = AuditBatchWriter(lambda: SqlUnitOfWork(engine))
    async with mcp_env(
        engine,
        box,
        audit=writer,
        mcp_url_override=os.environ["LT_MCP_URL"],
        RATE_TOOL_LISTS_PER_MIN=600,
    ) as env:
        env.entitlements.limits = PlanLimits(10, 100)
        await writer.start()
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(
            uvicorn.Config(env.app, log_level="warning", lifespan="on", access_log=False)
        )  # type: ignore[arg-type]
        task = asyncio.create_task(server.serve(sockets=[sock]))
        while not server.started:
            await asyncio.sleep(0.01)
        print(f"PORT={sock.getsockname()[1]}", flush=True)
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(
            None, sys.stdin.readline
        )  # the parent writes a line when the run is over
        server.should_exit = True
        await task
        await writer.stop()  # flush what is queued
        print(f"DROPPED={int(AUDIT_DROPPED._value.get())}", flush=True)
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
