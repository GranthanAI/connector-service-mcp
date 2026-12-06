"""connection_events, outbox, inbox (processed_events), idempotency keys and jobs."""

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

from connector.platform.db.tables import (
    connection_events,
    idempotency_keys,
    jobs,
    outbox,
    processed_events,
    tool_calls,
)
from connector.platform.events import OutboxEvent
from connector.platform.kafka.codec import EventCodec
from connector.platform.records import (
    ConnectionEventRecord,
    IdemBegin,
    IdemInProgress,
    IdemMismatch,
    IdemNew,
    IdemReplay,
    JobRecord,
    JobStatus,
    OutboxRecord,
    OutboxRow,
    Sealed,
    ToolCallRecord,
)


class SqlConnectionEventRepo:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def insert(self, rec: ConnectionEventRecord) -> None:
        await self._c.execute(
            sa.insert(connection_events).values(
                id=rec.id,
                connection_id=rec.connection_id,
                user_id=rec.user_id,
                kind=rec.kind,
                details=dict(rec.details),
                correlation_id=rec.correlation_id,
                at=rec.at,
            )
        )

    async def strip_labels(self, user_id: UUID) -> None:
        await self._c.execute(
            sa.update(connection_events)
            .where(connection_events.c.user_id == user_id)
            .values(
                details=connection_events.c.details.op("-")(sa.literal("account_label")).op("-")(
                    sa.literal("account_ref")
                )
            )
        )

    async def list_for_connection(self, conn_id: UUID, limit: int) -> list[ConnectionEventRecord]:
        q = (
            sa.select(connection_events)
            .where(connection_events.c.connection_id == conn_id)
            .order_by(connection_events.c.at.desc(), connection_events.c.id.desc())
            .limit(limit)
        )
        return [
            ConnectionEventRecord(
                id=r.id,
                connection_id=r.connection_id,
                user_id=r.user_id,
                kind=r.kind,
                at=r.at,
                details=r.details,
                correlation_id=r.correlation_id,
            )
            for r in (await self._c.execute(q)).all()
        ]


class SqlOutbox:
    def __init__(self, conn: AsyncConnection, codec: EventCodec | None = None) -> None:
        self._c = conn
        self._codec = codec or EventCodec()

    async def enqueue(self, event: OutboxEvent) -> None:
        """Validate against the strict schema and write the row in the caller's transaction."""
        await self.add(self._codec.encode(event))

    async def add(self, rec: OutboxRecord) -> None:
        await self._c.execute(
            sa.insert(outbox).values(
                topic=rec.topic,
                key=rec.key,
                event_type=rec.event_type,
                payload=rec.payload,
                headers=dict(rec.headers),
            )
        )

    async def fetch_unpublished(self, limit: int) -> list[OutboxRow]:
        """SKIP LOCKED, so two relays never publish the same row."""
        q = (
            sa.select(outbox)
            .where(outbox.c.published_at.is_(None))
            .order_by(outbox.c.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [
            OutboxRow(
                r.id,
                OutboxRecord(r.topic, r.key, r.event_type, bytes(r.payload), r.headers),
                r.created_at,
            )
            for r in (await self._c.execute(q)).all()
        ]

    async def mark_published(self, ids: Sequence[int], at: datetime) -> None:
        if ids:
            await self._c.execute(
                sa.update(outbox).where(outbox.c.id.in_(list(ids))).values(published_at=at)
            )


class SqlInbox:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def seen(self, consumer: str, event_id: str) -> bool:
        row = (
            await self._c.execute(
                sa.select(processed_events.c.event_id).where(
                    processed_events.c.consumer == consumer, processed_events.c.event_id == event_id
                )
            )
        ).first()
        return row is not None

    async def claim(self, consumer: str, event_id: str) -> bool:
        stmt = (
            pg_insert(processed_events)
            .values(consumer=consumer, event_id=event_id)
            .on_conflict_do_nothing()
        )
        return (await self._c.execute(stmt)).rowcount == 1


class SqlIdempotency:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def begin(
        self,
        scope: str,
        key: str,
        request_hash: str,
        now: datetime,
        lock_seconds: int,
        ttl_seconds: int = 86400,
    ) -> IdemBegin:
        locked_until = now + timedelta(seconds=lock_seconds)
        stmt = (
            pg_insert(idempotency_keys)
            .values(
                scope=scope,
                key=key,
                request_hash=request_hash,
                locked_until=locked_until,
                created_at=now,
            )
            .on_conflict_do_nothing()
        )
        if (await self._c.execute(stmt)).rowcount == 1:
            return IdemNew()
        row = (
            await self._c.execute(
                sa.select(idempotency_keys)
                .where(idempotency_keys.c.scope == scope, idempotency_keys.c.key == key)
                .with_for_update()
            )
        ).one()
        if row.created_at <= now - timedelta(
            seconds=ttl_seconds
        ):  # older than 24 h: a new request, not a replay
            await self._c.execute(
                sa.update(idempotency_keys)
                .where(idempotency_keys.c.scope == scope, idempotency_keys.c.key == key)
                .values(
                    request_hash=request_hash,
                    status_code=None,
                    response=None,
                    locked_until=locked_until,
                    created_at=now,
                )
            )
            return IdemNew()
        if row.request_hash != request_hash:
            return IdemMismatch()
        if row.status_code is not None:
            return IdemReplay(row.status_code, row.response or {})
        if row.locked_until is not None and row.locked_until > now:
            return IdemInProgress()
        await self._c.execute(  # the first attempt died without finishing: take it over
            sa.update(idempotency_keys)
            .where(idempotency_keys.c.scope == scope, idempotency_keys.c.key == key)
            .values(locked_until=locked_until)
        )
        return IdemNew()

    async def complete(
        self, scope: str, key: str, status_code: int, response: Mapping[str, Any]
    ) -> None:
        await self._c.execute(
            sa.update(idempotency_keys)
            .where(idempotency_keys.c.scope == scope, idempotency_keys.c.key == key)
            .values(status_code=status_code, response=dict(response), locked_until=None)
        )

    async def release(self, scope: str, key: str, *, force: bool = False) -> None:
        """Forget an attempt that failed with a server error, so the client can retry with the same key."""
        await self._c.execute(
            sa.delete(idempotency_keys).where(
                idempotency_keys.c.scope == scope,
                idempotency_keys.c.key == key,
                sa.true() if force else idempotency_keys.c.status_code.is_(None),
            )
        )

    async def delete_for_user(self, user_id: UUID) -> int:
        res = await self._c.execute(
            sa.delete(idempotency_keys).where(idempotency_keys.c.scope.startswith(f"{user_id}:"))
        )
        return int(res.rowcount)

    async def delete_older_than(self, cutoff: datetime) -> int:
        res = await self._c.execute(
            sa.delete(idempotency_keys).where(idempotency_keys.c.created_at < cutoff)
        )
        return int(res.rowcount)


def _job(row: Any) -> JobRecord:
    sealed = (
        Sealed(row.payload_key_id, bytes(row.payload_sealed))
        if row.payload_sealed is not None
        else None
    )
    return JobRecord(
        id=row.id,
        kind=row.kind,
        payload=row.payload,
        run_at=row.run_at,
        status=JobStatus(row.status),
        attempts=row.attempts,
        max_attempts=row.max_attempts,
        dedupe_key=row.dedupe_key,
        payload_sealed=sealed,
        locked_until=row.locked_until,
        last_error=row.last_error,
    )


class SqlJobs:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def enqueue(
        self,
        kind: str,
        payload: Mapping[str, Any],
        run_at: datetime,
        *,
        dedupe_key: str | None = None,
        payload_sealed: Sealed | None = None,
        max_attempts: int = 10,
    ) -> bool:
        stmt = (
            pg_insert(jobs)
            .values(
                kind=kind,
                payload=dict(payload),
                payload_sealed=payload_sealed.blob if payload_sealed else None,
                payload_key_id=payload_sealed.key_id if payload_sealed else None,
                dedupe_key=dedupe_key,
                run_at=run_at,
                max_attempts=max_attempts,
            )
            .on_conflict_do_nothing()
        )
        return (await self._c.execute(stmt)).rowcount == 1

    async def claim(
        self, limit: int, now: datetime, lock_seconds: int, kinds: Sequence[str] | None = None
    ) -> list[JobRecord]:
        """Due queued jobs, plus running jobs whose lease ran out (a crashed worker). SKIP LOCKED.
        With `kinds`, only jobs this worker has a handler for (a worker from an older release leaves new kinds alone)."""
        due = (
            sa.select(jobs.c.id)
            .where(
                jobs.c.kind.in_(list(kinds)) if kinds is not None else sa.true(),
                sa.or_(
                    sa.and_(jobs.c.status == "queued", jobs.c.run_at <= now),
                    sa.and_(jobs.c.status == "running", jobs.c.locked_until < now),
                ),
            )
            .order_by(jobs.c.run_at, jobs.c.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        stmt = (
            sa.update(jobs)
            .where(jobs.c.id.in_(due.scalar_subquery()))
            .values(
                status="running",
                attempts=jobs.c.attempts + 1,
                locked_until=now + timedelta(seconds=lock_seconds),
            )
            .returning(jobs)
        )
        rows = (await self._c.execute(stmt)).all()
        return sorted((_job(r) for r in rows), key=lambda j: (j.run_at, j.id))

    async def complete(self, job_id: int) -> None:
        await self._c.execute(
            sa.update(jobs).where(jobs.c.id == job_id).values(status="done", locked_until=None)
        )

    async def retry_or_die(self, job_id: int, error: str, retry_at: datetime) -> None:
        dead = jobs.c.attempts >= jobs.c.max_attempts
        await self._c.execute(
            sa.update(jobs)
            .where(jobs.c.id == job_id)
            .values(
                status=sa.case((dead, "dead"), else_="queued"),
                run_at=sa.case((dead, jobs.c.run_at), else_=retry_at),
                locked_until=None,
                last_error=error[:500],
            )
        )

    async def clear_payload(self, job_id: int) -> None:
        await self._c.execute(
            sa.update(jobs)
            .where(jobs.c.id == job_id)
            .values(payload={}, payload_sealed=None, payload_key_id=None)
        )


class SqlToolCalls:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def insert_many(self, rows: Sequence[ToolCallRecord]) -> None:
        if not rows:
            return
        await self._c.execute(
            sa.insert(tool_calls),
            [
                {
                    "id": r.id,
                    "at": r.at,
                    "user_id": r.user_id,
                    "connection_id": r.connection_id,
                    "app_id": r.app_id,
                    "tool": r.tool,
                    "risk": r.risk,
                    "status": r.status,
                    "latency_ms": r.latency_ms,
                    "result_chars": r.result_chars,
                    "truncated": r.truncated,
                    "request_message_id": r.request_message_id,
                    "trace_id": r.trace_id,
                }
                for r in rows
            ],
        )
