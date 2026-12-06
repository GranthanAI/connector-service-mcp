"""connections table. ConnectionRecord <-> row conversion lives here, not in domain."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from connector.connections.domain import Connection, ConnStatus
from connector.platform.db.tables import connections, credentials
from connector.platform.errors import AlreadyConnected
from connector.platform.ids import ConnectionId, UserId
from connector.platform.records import ConnectionRecord

ONE_LIVE_INDEX = "connections_one_live_per_app"


def to_record(row: Any) -> ConnectionRecord:
    return ConnectionRecord(
        id=row.id,
        user_id=row.user_id,
        app_id=row.app_id,
        status=ConnStatus(row.status),
        catalog_version=row.catalog_version,
        created_at=row.created_at,
        account_label=row.account_label,
        account_ref=row.account_ref,
        scopes=row.scopes,
        last_used_at=row.last_used_at,
        needs_reauth_since=row.needs_reauth_since,
        revoked_at=row.revoked_at,
        oauth_client_id=row.oauth_client_id,
        first_authorized_at=row.first_authorized_at,
    )


def to_domain(rec: ConnectionRecord) -> Connection:
    return Connection(
        id=ConnectionId(rec.id),
        user_id=UserId(rec.user_id),
        app_id=rec.app_id,
        status=rec.status,
        created_at=rec.created_at,
        needs_reauth_since=rec.needs_reauth_since,
        revoked_at=rec.revoked_at,
        last_used_at=rec.last_used_at,
    )


class SqlConnectionRepo:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def get(self, conn_id: UUID, *, for_update: bool = False) -> ConnectionRecord | None:
        q = sa.select(connections).where(connections.c.id == conn_id)
        if for_update:
            q = q.with_for_update()
        row = (await self._c.execute(q)).first()
        return to_record(row) if row else None

    async def get_live(self, user_id: UUID, app_id: str) -> ConnectionRecord | None:
        q = sa.select(connections).where(
            connections.c.user_id == user_id,
            connections.c.app_id == app_id,
            connections.c.status != "revoked",
        )
        row = (await self._c.execute(q)).first()
        return to_record(row) if row else None

    async def list_for_user(self, user_id: UUID, *, live_only: bool) -> list[ConnectionRecord]:
        q = sa.select(connections).where(connections.c.user_id == user_id)
        if live_only:
            q = q.where(connections.c.status != "revoked")
        q = q.order_by(connections.c.created_at, connections.c.id)
        return [to_record(r) for r in (await self._c.execute(q)).all()]

    async def insert(self, rec: ConnectionRecord) -> None:
        values = {
            "id": rec.id,
            "user_id": rec.user_id,
            "app_id": rec.app_id,
            "status": rec.status.value,
            "account_label": rec.account_label,
            "account_ref": rec.account_ref,
            "scopes": rec.scopes,
            "catalog_version": rec.catalog_version,
            "created_at": rec.created_at,
            "last_used_at": rec.last_used_at,
            "needs_reauth_since": rec.needs_reauth_since,
            "revoked_at": rec.revoked_at,
            "oauth_client_id": rec.oauth_client_id,
            "first_authorized_at": rec.first_authorized_at,
        }
        # A savepoint keeps the surrounding transaction usable after the unique violation.
        try:
            async with self._c.begin_nested():
                await self._c.execute(sa.insert(connections).values(**values))
        except IntegrityError as exc:
            if ONE_LIVE_INDEX in str(exc.orig):
                raise AlreadyConnected("a live connection to this app already exists") from None
            raise

    async def update_status(self, conn_id: UUID, status: ConnStatus, at: datetime) -> None:
        values: dict[str, Any] = {
            "status": status.value,
            "needs_reauth_since": at if status is ConnStatus.NEEDS_REAUTH else None,
        }
        if status is ConnStatus.REVOKED:
            values["revoked_at"] = at
        else:
            values["revoked_at"] = None
        await self._c.execute(
            sa.update(connections).where(connections.c.id == conn_id).values(**values)
        )

    async def update_account(
        self, conn_id: UUID, label: str | None, ref: str | None, scopes: str | None
    ) -> None:
        await self._c.execute(
            sa.update(connections)
            .where(connections.c.id == conn_id)
            .values(account_label=label, account_ref=ref, scopes=scopes)
        )

    async def touch(self, conn_ids: Sequence[UUID], at: datetime) -> None:
        if not conn_ids:
            return
        await self._c.execute(
            sa.update(connections)
            .where(connections.c.id.in_(list(conn_ids)))
            .values(last_used_at=at)
        )

    async def update_grant(
        self, conn_id: UUID, oauth_client_id: str | None, first_authorized_at: datetime
    ) -> None:
        """A reconnect: the grant now belongs to the current client and starts its 180 days again."""
        await self._c.execute(
            sa.update(connections)
            .where(connections.c.id == conn_id)
            .values(oauth_client_id=oauth_client_id, first_authorized_at=first_authorized_at)
        )

    async def refresh_candidates(
        self, *, used_since: datetime, expiring_before: datetime, idle_before: datetime, limit: int
    ) -> list[ConnectionRecord]:
        """Active connections with a refresh token that should be refreshed ahead of use, oldest refresh first:
        (a) used since `used_since` and the access token expires before `expiring_before`; or
        (b) not refreshed since `idle_before` (an app's idle limit on refresh tokens must not log users out)."""
        q = (
            sa.select(connections)
            .join(credentials, credentials.c.connection_id == connections.c.id)
            .where(
                connections.c.status == "active",
                credentials.c.refresh_token.is_not(None),
                sa.or_(
                    sa.and_(
                        connections.c.last_used_at >= used_since,
                        credentials.c.expires_at.is_not(None),
                        credentials.c.expires_at <= expiring_before,
                    ),
                    credentials.c.updated_at <= idle_before,
                ),
            )
            .order_by(credentials.c.updated_at, connections.c.id)
            .limit(limit)
        )
        return [to_record(r) for r in (await self._c.execute(q)).all()]
