"""Connection entity and its state machine (LLD 4.2).

(none) --connect--> ACTIVE <--refresh ok / reconnect ok-- NEEDS_REAUTH
ACTIVE --refresh fails / 2nd 401--> NEEDS_REAUTH
ACTIVE or NEEDS_REAUTH --disconnect / purge--> REVOKED (terminal)
"""

from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

from connector.platform.errors import InvalidTransition
from connector.platform.ids import ConnectionId, UserId


class ConnStatus(StrEnum):
    ACTIVE = "active"
    NEEDS_REAUTH = "needs_reauth"
    REVOKED = "revoked"


class ConnEvent(StrEnum):
    CONNECTED = "connected"  # (none) -> ACTIVE; and REAUTH_OK's twin for a fresh row
    REFRESH_FAILED = "refresh_failed"
    SECOND_401 = "second_401"
    REAUTH_OK = "reauth_ok"  # refresh ok or reconnect ok
    DISCONNECT = "disconnect"
    PURGE = "purge"


_TRANSITIONS: dict[tuple[ConnStatus, ConnEvent], ConnStatus] = {
    (ConnStatus.ACTIVE, ConnEvent.REFRESH_FAILED): ConnStatus.NEEDS_REAUTH,
    (ConnStatus.ACTIVE, ConnEvent.SECOND_401): ConnStatus.NEEDS_REAUTH,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.REAUTH_OK): ConnStatus.ACTIVE,
    (ConnStatus.ACTIVE, ConnEvent.DISCONNECT): ConnStatus.REVOKED,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.DISCONNECT): ConnStatus.REVOKED,
    (ConnStatus.ACTIVE, ConnEvent.PURGE): ConnStatus.REVOKED,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.PURGE): ConnStatus.REVOKED,
}


@dataclass(frozen=True)
class Connection:
    id: ConnectionId
    user_id: UserId
    app_id: str
    status: ConnStatus
    created_at: datetime
    needs_reauth_since: datetime | None = None
    revoked_at: datetime | None = None
    last_used_at: datetime | None = None

    @classmethod
    def connect(cls, id: ConnectionId, user_id: UserId, app_id: str, now: datetime) -> "Connection":
        """The (none) -> ACTIVE step: a new row."""
        return cls(id=id, user_id=user_id, app_id=app_id, status=ConnStatus.ACTIVE, created_at=now)

    @property
    def is_live(self) -> bool:
        return self.status is not ConnStatus.REVOKED

    def transition(self, event: ConnEvent, now: datetime) -> "Connection":
        target = _TRANSITIONS.get((self.status, event))
        if target is None:
            raise InvalidTransition(f"{event.value} is not allowed while {self.status.value}")
        if target is ConnStatus.NEEDS_REAUTH:
            return replace(self, status=target, needs_reauth_since=now)
        if target is ConnStatus.REVOKED:
            return replace(self, status=target, needs_reauth_since=None, revoked_at=now)
        return replace(self, status=target, needs_reauth_since=None)
