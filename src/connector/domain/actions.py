"""Pending write actions (LLD 4.7). Pure rules, built now so they are tested early; used in Phase 9.

PENDING --approve--> APPROVED --run ok--> DONE
   |                    '------run fail--> FAILED
   +--deny--> DENIED
   '--now > expires_at--> EXPIRED
"""

import json
import re
import unicodedata
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from connector.platform.errors import ActionExpired, ActionNotPending, InvalidTransition
from connector.platform.ids import ActionId, ConnectionId, UserId

ACTION_TTL = timedelta(minutes=10)
MAX_VALUE_CHARS = 80


class ActionStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    DENIED = "denied"
    EXPIRED = "expired"
    DONE = "done"
    FAILED = "failed"


class ActionEvent(StrEnum):
    APPROVE = "approve"
    DENY = "deny"
    EXPIRE = "expire"
    RUN_OK = "run_ok"
    RUN_FAILED = "run_failed"


@dataclass(frozen=True)
class PendingAction:
    id: ActionId
    user_id: UserId
    connection_id: ConnectionId
    tool: str
    summary: str
    status: ActionStatus
    created_at: datetime
    expires_at: datetime
    decided_at: datetime | None = None
    error_code: str | None = None

    @classmethod
    def new(
        cls,
        id: ActionId,
        user_id: UserId,
        connection_id: ConnectionId,
        tool: str,
        summary: str,
        now: datetime,
        ttl: timedelta = ACTION_TTL,
    ) -> "PendingAction":
        return cls(id, user_id, connection_id, tool, summary, ActionStatus.PENDING, now, now + ttl)

    def is_expired(self, now: datetime) -> bool:
        return now > self.expires_at

    def transition(
        self, event: ActionEvent, now: datetime, error_code: str | None = None
    ) -> "PendingAction":
        """The next state, or ActionNotPending / ActionExpired / InvalidTransition for anything not drawn."""
        if event in (ActionEvent.APPROVE, ActionEvent.DENY):
            if self.status is not ActionStatus.PENDING:
                raise ActionNotPending(f"action is {self.status.value}")
            if self.is_expired(now):
                raise ActionExpired("the action expired before it was decided")
            target = ActionStatus.APPROVED if event is ActionEvent.APPROVE else ActionStatus.DENIED
            return replace(self, status=target, decided_at=now)
        if event is ActionEvent.EXPIRE:
            if self.status is not ActionStatus.PENDING or not self.is_expired(now):
                raise InvalidTransition("only a pending action past its expiry can expire")
            return replace(self, status=ActionStatus.EXPIRED, decided_at=now)
        if self.status is not ActionStatus.APPROVED:
            raise InvalidTransition(f"{event.value} is not allowed while {self.status.value}")
        if event is ActionEvent.RUN_OK:
            return replace(self, status=ActionStatus.DONE, error_code=None)
        return replace(self, status=ActionStatus.FAILED, error_code=error_code)


_FIELD = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)\}")
_MISSING = object()


def _escape(text: str) -> str:
    out: list[str] = []
    for ch in text:
        if ch == "\n":
            out.append("\\n")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\r":
            out.append("\\r")
        elif unicodedata.category(ch).startswith("C") and ch != " ":
            out.append(f"\\u{ord(ch):04x}" if ord(ch) <= 0xFFFF else f"\\U{ord(ch):08x}")
        else:
            out.append(ch)
    return "".join(out)


def _show(value: Any) -> str:
    if isinstance(value, str):
        text = value
    elif value is None:
        text = "(none)"
    elif isinstance(value, bool | int | float):
        text = str(value)
    else:
        text = json.dumps(value, ensure_ascii=False, default=str)
    text = _escape(text)
    return text if len(text) <= MAX_VALUE_CHARS else text[: MAX_VALUE_CHARS - 1] + "…"


def _lookup(args: Any, path: str) -> Any:
    """Follow a dotted path through dicts and lists (`pages.0.properties.title`); _MISSING when any step is absent."""
    current: Any = args
    for part in path.split("."):
        if isinstance(current, dict):
            if part not in current:
                return _MISSING
            current = current[part]
        elif isinstance(current, list) and part.isdigit():
            index = int(part)
            if index >= len(current):
                return _MISSING
            current = current[index]
        else:
            return _MISSING
    return current


def render_summary(template: str, args: dict[str, Any]) -> str:
    """Substitutes `{field}` or `{dotted.path.0.field}` (dict keys and list indexes) from `args`. Each value is cut to 80 characters and has control characters escaped.
    Only fields the template names are read, and substituted text is never expanded again."""

    def sub(match: re.Match[str]) -> str:
        found = _lookup(args, match.group(1))
        return "(not set)" if found is _MISSING else _show(found)

    return _FIELD.sub(sub, template)
