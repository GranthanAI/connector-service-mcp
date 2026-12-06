"""pending_actions: write actions awaiting the user's decision. Args and results are sealed; nothing here sees plaintext."""

from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from connector.actions.domain import ActionStatus
from connector.platform.db.tables import pending_actions
from connector.platform.errors import ActionAlreadyPending
from connector.platform.records import ActionRecord, Sealed

ONE_PER_MESSAGE_INDEX = "pending_actions_one_per_message"
FINAL = ("denied", "expired", "done", "failed")


def to_record(row: Any) -> ActionRecord:
    return ActionRecord(
        id=row.id,
        user_id=row.user_id,
        connection_id=row.connection_id,
        tool=row.tool,
        args=Sealed(row.key_id, bytes(row.args)),
        summary=row.summary,
        status=ActionStatus(row.status),
        created_at=row.created_at,
        expires_at=row.expires_at,
        result=Sealed(row.key_id, bytes(row.result)) if row.result is not None else None,
        error_code=row.error_code,
        request_message_id=row.request_message_id,
        conversation_id=row.conversation_id,
        decided_at=row.decided_at,
        forced_args_applied=row.forced_args_applied,
        result_url=row.result_url,
        call_started_at=row.call_started_at,
    )


def _values(rec: ActionRecord) -> dict[str, Any]:
    if rec.result is not None and rec.result.key_id != rec.args.key_id:
        raise ValueError("args and result of an action must be sealed with the same key")
    return {
        "id": rec.id,
        "user_id": rec.user_id,
        "connection_id": rec.connection_id,
        "tool": rec.tool,
        "args": rec.args.blob,
        "key_id": rec.args.key_id,
        "summary": rec.summary,
        "status": rec.status.value,
        "result": rec.result.blob if rec.result else None,
        "error_code": rec.error_code,
        "request_message_id": rec.request_message_id,
        "conversation_id": rec.conversation_id,
        "created_at": rec.created_at,
        "expires_at": rec.expires_at,
        "decided_at": rec.decided_at,
        "forced_args_applied": rec.forced_args_applied,
        "result_url": rec.result_url,
        "call_started_at": rec.call_started_at,
    }


class SqlActions:
    def __init__(self, conn: AsyncConnection) -> None:
        self._c = conn

    async def insert(self, rec: ActionRecord) -> None:
        # A savepoint keeps the surrounding transaction usable after the unique violation.
        try:
            async with self._c.begin_nested():
                await self._c.execute(sa.insert(pending_actions).values(**_values(rec)))
        except IntegrityError as exc:
            if ONE_PER_MESSAGE_INDEX in str(exc.orig):
                raise ActionAlreadyPending(
                    "an action is already waiting for this message"
                ) from None
            raise

    async def get(self, action_id: UUID, *, for_update: bool = False) -> ActionRecord | None:
        q = sa.select(pending_actions).where(pending_actions.c.id == action_id)
        if for_update:
            q = q.with_for_update()
        row = (await self._c.execute(q)).first()
        return to_record(row) if row else None

    async def update(self, rec: ActionRecord) -> None:
        values = _values(rec)
        del values["id"]
        await self._c.execute(
            sa.update(pending_actions).where(pending_actions.c.id == rec.id).values(**values)
        )

    async def pending_for_message(
        self, user_id: UUID, request_message_id: str
    ) -> ActionRecord | None:
        row = (
            await self._c.execute(
                sa.select(pending_actions).where(
                    pending_actions.c.user_id == user_id,
                    pending_actions.c.request_message_id == request_message_id,
                    pending_actions.c.status == "pending",
                )
            )
        ).first()
        return to_record(row) if row else None

    async def due(self, now: datetime, limit: int) -> list[ActionRecord]:
        """Pending actions past their expiry, locked (SKIP LOCKED) so two workers never expire the same one."""
        q = (
            sa.select(pending_actions)
            .where(pending_actions.c.status == "pending", pending_actions.c.expires_at < now)
            .order_by(pending_actions.c.expires_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [to_record(r) for r in (await self._c.execute(q)).all()]

    async def stuck(self, before: datetime, limit: int) -> list[ActionRecord]:
        """Approved actions decided before `before` that never got an outcome (their process died), locked."""
        q = (
            sa.select(pending_actions)
            .where(pending_actions.c.status == "approved", pending_actions.c.decided_at < before)
            .order_by(pending_actions.c.decided_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [to_record(r) for r in (await self._c.execute(q)).all()]

    async def writes_since(self, user_id: UUID, since: datetime) -> int:
        """Approved writes that ran (or may have run) since `since`: status done, or failed with an unknown outcome."""
        q = sa.select(sa.func.count()).where(
            pending_actions.c.user_id == user_id,
            pending_actions.c.decided_at >= since,
            sa.or_(
                pending_actions.c.status == "done",
                sa.and_(
                    pending_actions.c.status == "failed",
                    pending_actions.c.error_code == "OUTCOME_UNKNOWN",
                ),
            ),
        )
        return int((await self._c.execute(q)).scalar_one())

    async def delete_for_user(self, user_id: UUID) -> int:
        res = await self._c.execute(
            sa.text("SELECT connector_delete_user_actions(:u)"), {"u": user_id}
        )
        return int(res.scalar_one())
