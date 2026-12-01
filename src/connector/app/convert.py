"""Record -> domain conversions shared by the use cases."""

from connector.app.records import ConnectionRecord
from connector.domain.connection import Connection
from connector.domain.ids import ConnectionId, UserId


def domain_connection(rec: ConnectionRecord) -> Connection:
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
