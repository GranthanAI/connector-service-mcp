"""credentials and oauth_clients tables: sealed blobs only, plaintext never reaches this layer."""

from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

from connector.platform.db.tables import credentials, oauth_clients
from connector.platform.records import CredentialRecord, OAuthClientRecord, Sealed


def _cred(row: Any) -> CredentialRecord:
    return CredentialRecord(
        connection_id=row.connection_id,
        access_token=Sealed(row.key_id, bytes(row.access_token)),
        refresh_token=Sealed(row.key_id, bytes(row.refresh_token))
        if row.refresh_token is not None
        else None,
        expires_at=row.expires_at,
        updated_at=row.updated_at,
    )


class SqlCredentialRepo:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def get(self, conn_id: UUID, *, for_update: bool = False) -> CredentialRecord | None:
        q = sa.select(credentials).where(credentials.c.connection_id == conn_id)
        if for_update:
            q = q.with_for_update()
        row = (await self._c.execute(q)).first()
        return _cred(row) if row else None

    async def upsert(self, rec: CredentialRecord) -> None:
        values = {
            "connection_id": rec.connection_id,
            "access_token": rec.access_token.blob,
            "refresh_token": rec.refresh_token.blob if rec.refresh_token else None,
            "key_id": rec.key_id,
            "expires_at": rec.expires_at,
            "updated_at": rec.updated_at,
        }
        stmt = pg_insert(credentials).values(**values)
        update = {k: v for k, v in values.items() if k != "connection_id"}
        await self._c.execute(
            stmt.on_conflict_do_update(index_elements=["connection_id"], set_=update)
        )

    async def delete(self, conn_id: UUID) -> None:
        await self._c.execute(sa.delete(credentials).where(credentials.c.connection_id == conn_id))

    async def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[CredentialRecord]]:
        """Keyset pages by connection id, so rows re-sealed under a new key while iterating are not revisited."""
        last: UUID | None = None
        while True:
            q = sa.select(credentials).where(credentials.c.key_id == key_id)
            if last is not None:
                q = q.where(credentials.c.connection_id > last)
            q = q.order_by(credentials.c.connection_id).limit(batch)
            rows = (await self._c.execute(q)).all()
            if not rows:
                return
            yield [_cred(r) for r in rows]
            last = rows[-1].connection_id


def _client(row: Any) -> OAuthClientRecord:
    secret = Sealed(row.key_id, bytes(row.client_secret)) if row.client_secret is not None else None
    return OAuthClientRecord(
        app_id=row.app_id,
        client_id=row.client_id,
        client_secret=secret,
        source=row.source,
        auth_server_meta=row.auth_server_meta,
        registered_at=row.registered_at,
        redirect_uris=tuple(row.redirect_uris or ()),
        issuer=row.issuer,
        is_current=row.is_current,
        broken_at=row.broken_at,
    )


class SqlOAuthClientRepo:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def get(self, app_id: str) -> OAuthClientRecord | None:
        """The app's current client."""
        q = sa.select(oauth_clients).where(
            oauth_clients.c.app_id == app_id, oauth_clients.c.is_current.is_(True)
        )
        row = (await self._c.execute(q)).first()
        return _client(row) if row else None

    async def get_by_id(self, app_id: str, client_id: str) -> OAuthClientRecord | None:
        q = sa.select(oauth_clients).where(
            oauth_clients.c.app_id == app_id, oauth_clients.c.client_id == client_id
        )
        row = (await self._c.execute(q)).first()
        return _client(row) if row else None

    async def list_for_app(self, app_id: str) -> list[OAuthClientRecord]:
        q = (
            sa.select(oauth_clients)
            .where(oauth_clients.c.app_id == app_id)
            .order_by(oauth_clients.c.registered_at)
        )
        return [_client(r) for r in (await self._c.execute(q)).all()]

    async def upsert(self, rec: OAuthClientRecord) -> None:
        """Insert or update one client. A current client replaces the app's previous current one (only one per app)."""
        if rec.is_current:
            await self._c.execute(
                sa.update(oauth_clients)
                .where(
                    oauth_clients.c.app_id == rec.app_id, oauth_clients.c.client_id != rec.client_id
                )
                .values(is_current=False)
            )
        values = {
            "app_id": rec.app_id,
            "client_id": rec.client_id,
            "client_secret": rec.client_secret.blob if rec.client_secret else None,
            "key_id": rec.client_secret.key_id if rec.client_secret else None,
            "source": rec.source,
            "auth_server_meta": dict(rec.auth_server_meta),
            "registered_at": rec.registered_at,
            "redirect_uris": list(rec.redirect_uris),
            "issuer": rec.issuer,
            "is_current": rec.is_current,
            "broken_at": rec.broken_at,
        }
        stmt = pg_insert(oauth_clients).values(**values)
        update = {k: v for k, v in values.items() if k not in ("app_id", "client_id")}
        await self._c.execute(
            stmt.on_conflict_do_update(index_elements=["app_id", "client_id"], set_=update)
        )

    async def set_current(self, app_id: str, client_id: str) -> None:
        await self._c.execute(
            sa.update(oauth_clients)
            .where(oauth_clients.c.app_id == app_id)
            .values(is_current=False)
        )
        await self._c.execute(
            sa.update(oauth_clients)
            .where(oauth_clients.c.app_id == app_id, oauth_clients.c.client_id == client_id)
            .values(is_current=True)
        )

    async def mark_broken(self, app_id: str, client_id: str, at: datetime) -> None:
        await self._c.execute(
            sa.update(oauth_clients)
            .where(oauth_clients.c.app_id == app_id, oauth_clients.c.client_id == client_id)
            .values(broken_at=at)
        )

    async def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[OAuthClientRecord]]:
        last: tuple[str, str] | None = None
        while True:
            q = sa.select(oauth_clients).where(oauth_clients.c.key_id == key_id)
            if last is not None:
                q = q.where(
                    sa.tuple_(oauth_clients.c.app_id, oauth_clients.c.client_id) > sa.tuple_(*last)
                )
            q = q.order_by(oauth_clients.c.app_id, oauth_clients.c.client_id).limit(batch)
            rows = (await self._c.execute(q)).all()
            if not rows:
                return
            yield [_client(r) for r in rows]
            last = (rows[-1].app_id, rows[-1].client_id)
