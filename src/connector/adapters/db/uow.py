"""SqlUnitOfWork: one transaction per use case or job; every repository shares its connection.

Lock order (LLD 8.2). A use case that locks more than one row takes them in this order, so two transactions can
never deadlock:

    connections row -> credentials row -> pending_actions row

and never rows of two different users in one transaction.

Rolled back unless `commit()` was called. READ COMMITTED (set on the engine).
"""

from types import TracebackType
from typing import Self

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncTransaction

from connector.adapters.db.repos.connections import SqlConnectionRepo
from connector.adapters.db.repos.credentials import SqlCredentialRepo, SqlOAuthClientRepo
from connector.adapters.db.repos.housekeeping import SqlDeletedUsers, SqlMaintenance
from connector.adapters.db.repos.plumbing import (
    SqlConnectionEventRepo,
    SqlIdempotency,
    SqlInbox,
    SqlJobs,
    SqlOutbox,
    SqlToolCalls,
)
from connector.adapters.kafka.codec import EventCodec
from connector.app.ports import ActionRepo


class SqlUnitOfWork:
    def __init__(
        self, engine: AsyncEngine, lock_timeout_ms: int = 2000, codec: EventCodec | None = None
    ) -> None:
        self._engine = engine
        self._codec = codec
        self._lock_timeout_ms = lock_timeout_ms
        self._conn: AsyncConnection | None = None
        self._trans: AsyncTransaction | None = None

    @property
    def actions(self) -> ActionRepo:
        raise NotImplementedError("pending actions arrive in Phase 9 (migration 0006)")

    async def __aenter__(self) -> Self:
        conn = await self._engine.connect()
        self._conn = conn
        self._trans = await conn.begin()
        await conn.execute(sa.text(f"SET LOCAL lock_timeout = '{int(self._lock_timeout_ms)}ms'"))
        self.connections = SqlConnectionRepo(conn)
        self.credentials = SqlCredentialRepo(conn)
        self.oauth_clients = SqlOAuthClientRepo(conn)
        self.conn_events = SqlConnectionEventRepo(conn)
        self.outbox = SqlOutbox(conn, self._codec)
        self.inbox = SqlInbox(conn)
        self.idempotency = SqlIdempotency(conn)
        self.jobs = SqlJobs(conn)
        self.tool_calls = SqlToolCalls(conn)
        self.deleted_users = SqlDeletedUsers(conn)
        self.maintenance = SqlMaintenance(conn)
        return self

    async def commit(self) -> None:
        if self._trans is not None and self._trans.is_active:
            await self._trans.commit()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if self._trans is not None and self._trans.is_active:
                await self._trans.rollback()
        finally:
            if self._conn is not None:
                await self._conn.close()
            self._conn = None
            self._trans = None
