"""deleted_users (tombstones) and the maintenance queries of the worker: partitions, audit anonymising, idempotency
GC, re-encryption scans, counts. Everything here is plain SQL on one connection (one unit of work)."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

from connector.platform.db import partitions
from connector.platform.db.repos.actions import to_record as action_record
from connector.platform.db.repos.credentials import _client, _cred
from connector.platform.db.tables import (
    connections,
    credentials,
    deleted_users,
    idempotency_keys,
    jobs,
    oauth_clients,
    pending_actions,
    tool_calls,
)
from connector.platform.records import (
    ActionRecord,
    CredentialRecord,
    DeletedUserRecord,
    JobRecord,
    OAuthClientRecord,
    Sealed,
)

COUNTED_TABLES = (
    "connections",
    "credentials",
    "deleted_users",
    "idempotency_keys",
    "jobs",
    "outbox",
    "processed_events",
    "connection_events",
)


def _tombstone(row: Any) -> DeletedUserRecord:
    return DeletedUserRecord(row.user_id, row.event_id, row.deleted_at, row.purged_at)


class SqlDeletedUsers:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def tombstone(self, user_id: UUID, event_id: str, at: datetime) -> bool:
        """True when the user was not tombstoned before. An existing row keeps its first event id and time."""
        stmt = (
            pg_insert(deleted_users)
            .values(user_id=user_id, event_id=event_id, deleted_at=at)
            .on_conflict_do_nothing()
        )
        return (await self._c.execute(stmt)).rowcount == 1

    async def get(self, user_id: UUID) -> DeletedUserRecord | None:
        row = (
            await self._c.execute(
                sa.select(deleted_users).where(deleted_users.c.user_id == user_id)
            )
        ).first()
        return _tombstone(row) if row else None

    async def mark_purged(self, user_id: UUID, at: datetime) -> None:
        await self._c.execute(
            sa.update(deleted_users).where(deleted_users.c.user_id == user_id).values(purged_at=at)
        )

    async def needing_sweep(self, limit: int) -> list[UUID]:
        """Tombstoned users that still have something: a live connection, credentials, an unpurged tombstone, or
        audit rows that still carry their user id."""
        live = sa.exists().where(
            connections.c.user_id == deleted_users.c.user_id, connections.c.status != "revoked"
        )
        creds = sa.exists().where(
            credentials.c.connection_id == connections.c.id,
            connections.c.user_id == deleted_users.c.user_id,
        )
        audit = sa.exists().where(tool_calls.c.user_id == deleted_users.c.user_id)
        q = (
            sa.select(deleted_users.c.user_id)
            .where(sa.or_(deleted_users.c.purged_at.is_(None), live, creds, audit))
            .order_by(deleted_users.c.deleted_at, deleted_users.c.user_id)
            .limit(limit)
        )
        return [r.user_id for r in (await self._c.execute(q)).all()]


class SqlMaintenance:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    # --- audit table ---

    async def null_tool_call_user(self, user_id: UUID, limit: int) -> int:
        res = await self._c.execute(
            sa.text("SELECT connector_null_tool_call_user(:u, :n)"), {"u": user_id, "n": limit}
        )
        return int(res.scalar_one())

    async def ensure_partitions(self, months_ahead: int) -> int:
        return await partitions.ensure_partitions(self._c, months_ahead)

    async def drop_partitions(self, months: int, now: datetime) -> list[str]:
        return await partitions.drop_older_than(self._c, months, now)

    # --- idempotency ---

    async def delete_expired_idempotency(
        self, now: datetime, *, default_ttl_s: int, short_suffixes: Mapping[str, int]
    ) -> int:
        """Rows past their route's TTL: `short_suffixes` maps a route template's end (for example "/connect") to its
        TTL in seconds; every other route uses `default_ttl_s`."""
        ttl = sa.case(
            *[
                (idempotency_keys.c.scope.like(f"%{suffix}"), sa.cast(seconds, sa.Float))
                for suffix, seconds in short_suffixes.items()
            ],
            else_=sa.cast(default_ttl_s, sa.Float),
        )
        res = await self._c.execute(
            sa.delete(idempotency_keys).where(
                idempotency_keys.c.created_at
                < sa.literal(now) - sa.func.make_interval(0, 0, 0, 0, 0, 0, ttl)
            )
        )
        return int(res.rowcount)

    # --- re-encryption scans (keyset pages, rows whose key is not the current one) ---

    async def credentials_not_key(
        self, current: str, after: UUID | None, limit: int
    ) -> list[CredentialRecord]:
        q = sa.select(credentials).where(credentials.c.key_id != current)
        if after is not None:
            q = q.where(credentials.c.connection_id > after)
        q = q.order_by(credentials.c.connection_id).limit(limit).with_for_update()
        return [_cred(r) for r in (await self._c.execute(q)).all()]

    async def clients_not_key(
        self, current: str, after: tuple[str, str] | None, limit: int
    ) -> list[OAuthClientRecord]:
        q = sa.select(oauth_clients).where(
            oauth_clients.c.client_secret.is_not(None), oauth_clients.c.key_id != current
        )
        if after is not None:
            q = q.where(
                sa.tuple_(oauth_clients.c.app_id, oauth_clients.c.client_id) > sa.tuple_(*after)
            )
        q = (
            q.order_by(oauth_clients.c.app_id, oauth_clients.c.client_id)
            .limit(limit)
            .with_for_update()
        )
        return [_client(r) for r in (await self._c.execute(q)).all()]

    async def clear_action_blobs(self, cutoff: datetime, limit: int) -> int:
        doomed = (
            sa.select(pending_actions.c.id)
            .where(
                pending_actions.c.status.in_(("denied", "expired", "done", "failed")),
                pending_actions.c.decided_at < cutoff,
                sa.or_(
                    sa.func.length(pending_actions.c.args) > 0,
                    pending_actions.c.result.is_not(None),
                ),
            )
            .limit(limit)
        )
        res = await self._c.execute(
            sa.update(pending_actions)
            .where(pending_actions.c.id.in_(doomed.scalar_subquery()))
            .values(args=b"", result=None)
        )
        return int(res.rowcount)

    async def actions_not_key(
        self, current: str, after: UUID | None, limit: int
    ) -> list[ActionRecord]:
        q = sa.select(pending_actions).where(
            pending_actions.c.key_id != current, sa.func.length(pending_actions.c.args) > 0
        )
        if after is not None:
            q = q.where(pending_actions.c.id > after)
        q = q.order_by(pending_actions.c.id).limit(limit).with_for_update()
        return [action_record(r) for r in (await self._c.execute(q)).all()]

    async def replace_action_sealed(
        self, action_id: UUID, args: Sealed, result: Sealed | None
    ) -> None:
        await self._c.execute(
            sa.update(pending_actions)
            .where(pending_actions.c.id == action_id)
            .values(args=args.blob, key_id=args.key_id, result=result.blob if result else None)
        )

    async def jobs_not_key(self, current: str, after_id: int, limit: int) -> list[JobRecord]:
        from connector.platform.db.repos.plumbing import _job

        q = (
            sa.select(jobs)
            .where(
                jobs.c.payload_sealed.is_not(None),
                jobs.c.payload_key_id != current,
                jobs.c.id > after_id,
            )
            .order_by(jobs.c.id)
            .limit(limit)
            .with_for_update()
        )
        return [_job(r) for r in (await self._c.execute(q)).all()]

    async def replace_job_sealed(self, job_id: int, sealed: Sealed) -> None:
        await self._c.execute(
            sa.update(jobs)
            .where(jobs.c.id == job_id)
            .values(payload_sealed=sealed.blob, payload_key_id=sealed.key_id)
        )

    async def idempotency_not_key(
        self, current: str, after: tuple[str, str] | None, limit: int
    ) -> list[tuple[str, str, Mapping[str, Any]]]:
        sealed_rows = idempotency_keys.c.response["sealed"].is_not(None)
        q = sa.select(
            idempotency_keys.c.scope, idempotency_keys.c.key, idempotency_keys.c.response
        ).where(sealed_rows, idempotency_keys.c.response["key_id"].astext != current)
        if after is not None:
            q = q.where(
                sa.tuple_(idempotency_keys.c.scope, idempotency_keys.c.key) > sa.tuple_(*after)
            )
        q = (
            q.order_by(idempotency_keys.c.scope, idempotency_keys.c.key)
            .limit(limit)
            .with_for_update()
        )
        return [(r.scope, r.key, r.response) for r in (await self._c.execute(q)).all()]

    async def replace_idempotency_response(
        self, scope: str, key: str, response: Mapping[str, Any]
    ) -> None:
        await self._c.execute(
            sa.update(idempotency_keys)
            .where(idempotency_keys.c.scope == scope, idempotency_keys.c.key == key)
            .values(response=dict(response))
        )

    # --- counts ---

    async def connection_counts(self) -> dict[tuple[str, str], int]:
        rows = (
            await self._c.execute(
                sa.select(connections.c.app_id, connections.c.status, sa.func.count()).group_by(
                    connections.c.app_id, connections.c.status
                )
            )
        ).all()
        return {(r[0], str(r[1])): int(r[2]) for r in rows}

    async def table_counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for name in COUNTED_TABLES:
            out[name] = int(
                (await self._c.execute(sa.text(f"SELECT count(*) FROM {name}"))).scalar_one()
            )
        return out
