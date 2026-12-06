"""Write actions the user must approve (LLD 4.7, 5.3, HLD flow 7).

A write tool call never runs at once. `CreatePendingAction` stores it (arguments sealed, plus anything the catalogue forces,
so the user approves exactly what runs) and `CallTool` answers `confirmation_required`. Only when the user presses Allow
does `ApproveAction` run it, once, with the stored arguments, after checking everything again, because minutes may have
passed: the account still exists, the connection is active, the plan still allows writes, today's count is under the
limit, the tool is still a write tool, and the app's schema still accepts the arguments.

Never retried: a write that was sent and whose answer was lost ends `failed` with OUTCOME_UNKNOWN ("check the app").
`GET /actions/{id}` gives the card everything it shows and never returns the arguments.
"""

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, time, timedelta
from typing import Any, Protocol
from uuid import UUID

import structlog

from connector.actions.domain import (
    ACTION_TTL,
    ActionEvent,
    ActionStatus,
    PendingAction,
    render_summary,
)
from connector.connections.domain import ConnStatus
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.domain import AppSpec, Catalog, Risk, ToolSpec
from connector.oauth.domain.oauth import host_allowed
from connector.platform import events
from connector.platform.aad import aad_action_args, aad_action_result
from connector.platform.calendar import IST, ist_day, seconds_until_ist_midnight
from connector.platform.context import RequestContext
from connector.platform.errors import (
    ActionAlreadyPending,
    ActionExpired,
    ActionNotFound,
    ActionNotPending,
    ActionStale,
    ConnectorError,
    InvalidArgs,
    NeedsReauth,
    NotConnected,
    OutcomeUnknown,
    ToolNotAllowed,
    WriteLimitReached,
    WriteNotInPlan,
)
from connector.platform.ids import ActionId, ConnectionId, UserId
from connector.platform.limits import UNLIMITED, can_write
from connector.platform.observability import STUCK_ACTIONS
from connector.platform.plan_gate import PlanGate
from connector.platform.ports import (
    AuditSink,
    Clock,
    IdGenerator,
    Metrics,
    SecretCipher,
    UnitOfWork,
)
from connector.platform.records import ActionRecord, ConnectionRecord, ToolCallRecord
from connector.tools.domain.results import flatten_content, truncate_text

log = structlog.get_logger("connector.actions")
EXCERPT_CHARS = 300
URL = re.compile(r"https://[^\s)\]\"'<>]+")
DUE_BATCH = 100


class WriteCountStore(Protocol):
    """The day's reserved write slots, in Valkey. `None` from reserve means "unavailable": the caller counts in the database."""

    async def get(self, user_id: UUID, day: Any) -> int | None: ...
    async def seed(self, user_id: UUID, day: Any, value: int) -> None: ...
    async def reserve(self, user_id: UUID, day: Any, cap: int) -> bool | None: ...
    async def release(self, user_id: UUID, day: Any) -> None: ...


class WriteCounter:
    """Today's write count (the IST day) with a reservation step, so two approvals at once cannot both take the last slot."""

    def __init__(
        self, store: WriteCountStore, uow_factory: Callable[[], UnitOfWork], clock: Clock
    ) -> None:
        self._store = store
        self._uow_factory = uow_factory
        self._clock = clock

    def _day_start(self) -> datetime:
        return datetime.combine(ist_day(self._clock.now()), time.min, tzinfo=IST)

    async def used_today(self, user_id: UUID) -> int:
        cached = await self._store.get(user_id, ist_day(self._clock.now()))
        if cached is not None:
            return cached
        async with self._uow_factory() as uow:
            return await uow.actions.writes_since(user_id, self._day_start())

    async def reserve(self, user_id: UUID, cap: int) -> None:
        """Take a slot or raise WriteLimitReached (retry after the next IST midnight)."""
        if cap == UNLIMITED:
            return
        day = ist_day(self._clock.now())
        if (
            await self._store.get(user_id, day) is None
        ):  # a new day, or Valkey lost its keys: start from the database
            async with self._uow_factory() as uow:
                seed = await uow.actions.writes_since(user_id, self._day_start())
            await self._store.seed(user_id, day, seed)
        taken = await self._store.reserve(user_id, day, cap)
        if taken is None:  # Valkey is down: the database count decides
            async with self._uow_factory() as uow:
                taken = await uow.actions.writes_since(user_id, self._day_start()) < cap
        if not taken:
            raise WriteLimitReached(
                "today's limit for actions in connected apps is used up",
                retry_after=seconds_until_ist_midnight(self._clock.now()),
            )

    async def release(self, user_id: UUID, cap: int) -> None:
        if cap != UNLIMITED:
            await self._store.release(user_id, ist_day(self._clock.now()))


@dataclass(frozen=True)
class CallToolConfirm:
    action_id: UUID
    app_id: str
    tool: str
    summary: str
    expires_at: datetime


@dataclass(frozen=True)
class ActionView:
    id: UUID
    status: str
    app_id: str
    app_name: str
    icon: str
    tool: str
    summary: str
    created_at: datetime
    expires_at: datetime
    decided_at: datetime | None = None
    error_code: str | None = None
    result_url: str | None = None
    result_excerpt: str | None = None


def _domain(rec: ActionRecord) -> PendingAction:
    return PendingAction(
        ActionId(rec.id), UserId(rec.user_id), ConnectionId(rec.connection_id), rec.tool, rec.summary,
        rec.status, rec.created_at, rec.expires_at, rec.decided_at, rec.error_code,
    )  # fmt: skip


def _apply(rec: ActionRecord, domain: PendingAction) -> ActionRecord:
    return replace(
        rec, status=domain.status, decided_at=domain.decided_at, error_code=domain.error_code
    )


class CreatePendingAction:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        cipher: SecretCipher,
        ids: IdGenerator,
        clock: Clock,
    ) -> None:
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._ids = ids
        self._clock = clock

    async def __call__(
        self,
        *,
        user_id: UUID,
        conn: ConnectionRecord,
        exposed_tool: str,
        spec: ToolSpec,
        args: dict[str, Any],
        request_message_id: str | None,
        conversation_id: str | None,
    ) -> ActionRecord:
        assert spec.summary_template  # the catalogue refuses a write tool without one
        now = self._clock.now()
        action_id = self._ids.new()
        rec = ActionRecord(
            id=action_id,
            user_id=user_id,
            connection_id=conn.id,
            tool=exposed_tool,
            args=self._cipher.encrypt(
                json.dumps(args).encode(), aad_action_args(action_id, user_id)
            ),
            summary=render_summary(spec.summary_template, args),
            status=ActionStatus.PENDING,
            created_at=now,
            expires_at=now + ACTION_TTL,
            request_message_id=request_message_id,
            conversation_id=conversation_id,
            forced_args_applied=bool(spec.forced_args),
        )
        async with self._uow_factory() as uow:
            if request_message_id:
                first = await uow.actions.pending_for_message(user_id, request_message_id)
                if first is not None:
                    raise ActionAlreadyPending(
                        "an action is already waiting for this message", action_id=str(first.id)
                    )
            await uow.actions.insert(rec)
            await uow.commit()
        return rec


class ActionViews:
    """Builds what the card shows from a stored action. Never includes the arguments."""

    def __init__(self, catalog: Catalog, cipher: SecretCipher) -> None:
        self._catalog = catalog
        self._cipher = cipher

    def view(self, rec: ActionRecord) -> ActionView:
        app_id, _ = self._catalog.split(rec.tool)
        app = self._catalog.app(app_id)
        excerpt = None
        if rec.status is ActionStatus.DONE and rec.result is not None:
            try:
                text = self._cipher.decrypt(
                    rec.result, aad_action_result(rec.id, rec.user_id)
                ).decode()
                excerpt = text[:EXCERPT_CHARS]
            except Exception:  # an unreadable result must not break the card
                excerpt = None
        return ActionView(
            id=rec.id, status=rec.status.value, app_id=app_id, app_name=app.name, icon=app.icon or app_id,
            tool=rec.tool, summary=rec.summary, created_at=rec.created_at, expires_at=rec.expires_at,
            decided_at=rec.decided_at, error_code=rec.error_code, result_url=rec.result_url, result_excerpt=excerpt,
        )  # fmt: skip


class GetAction:
    def __init__(self, uow_factory: Callable[[], UnitOfWork], views: ActionViews) -> None:
        self._uow_factory = uow_factory
        self._views = views

    async def __call__(self, ctx: RequestContext, action_id: UUID) -> ActionView:
        async with self._uow_factory() as uow:
            rec = await uow.actions.get(action_id)
        if rec is None or rec.user_id != ctx.user_id:
            raise ActionNotFound("no such action")  # the same answer for "missing" and "not yours"
        return self._views.view(rec)


class DenyAction:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        views: ActionViews,
        ids: IdGenerator,
        clock: Clock,
    ) -> None:
        self._uow_factory = uow_factory
        self._views = views
        self._ids = ids
        self._clock = clock

    async def __call__(self, ctx: RequestContext, action_id: UUID) -> ActionView:
        now = self._clock.now()
        async with self._uow_factory() as uow:
            rec = await uow.actions.get(action_id, for_update=True)
            if rec is None or rec.user_id != ctx.user_id:
                raise ActionNotFound("no such action")
            domain = _domain(rec)
            if rec.status is ActionStatus.PENDING and domain.is_expired(now):
                await _finish(
                    uow,
                    self._ids,
                    now,
                    ctx,
                    _apply(rec, domain.transition(ActionEvent.EXPIRE, now)),
                    "expired",
                )
                await uow.commit()
                raise ActionExpired("the action expired before it was decided")
            denied = _apply(
                rec, domain.transition(ActionEvent.DENY, now)
            )  # ActionNotPending unless pending
            await _finish(uow, self._ids, now, ctx, denied, "denied")
            await uow.commit()
        return self._views.view(denied)


NOT_RUN = "NOT_RUN"  # approved, but the process died before the request was sent: it did not run, and is not a write
STUCK_AFTER = timedelta(minutes=2)  # TOOL_CALL_DEADLINE_S (12 s) plus a generous margin


@dataclass(frozen=True)
class StuckResult:
    not_run: int = 0
    unknown: int = 0


class StuckActions:
    """The `stuck_actions` job body: an approved action whose process died, found two minutes later.

    No `call_started_at`: the request was never sent -> failed / NOT_RUN, its slot goes back (not a write). With one: it may
    have been sent -> failed / OUTCOME_UNKNOWN, and it stays counted (the slot was taken at approval)."""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        ids: IdGenerator,
        clock: Clock,
        plan_gate: PlanGate,
        counter: WriteCounter,
    ) -> None:
        self._uow_factory = uow_factory
        self._ids = ids
        self._clock = clock
        self._plan_gate = plan_gate
        self._counter = counter

    async def __call__(self) -> StuckResult:
        now = self._clock.now()
        released: list[UUID] = []
        unknown = 0
        async with self._uow_factory() as uow:
            for rec in await uow.actions.stuck(now - STUCK_AFTER, DUE_BATCH):
                code = "OUTCOME_UNKNOWN" if rec.call_started_at is not None else NOT_RUN
                domain = _domain(rec).transition(ActionEvent.RUN_FAILED, now, code)
                ctx = RequestContext(
                    correlation_id=f"stuck:{rec.id}", user_id=rec.user_id, caller="system"
                )
                await _finish(uow, self._ids, now, ctx, _apply(rec, domain), "failed")
                if code == NOT_RUN:
                    released.append(rec.user_id)
                else:
                    unknown += 1
            await uow.commit()
        for user_id in released:  # best effort: Valkey is only a cache of the day's count
            try:
                limits = await self._plan_gate.for_calls(user_id)
                await self._counter.release(user_id, limits.connector_writes_per_day)
            except ConnectorError:
                log.warning("stuck_action_slot_not_released")
        if released or unknown:
            STUCK_ACTIONS.labels("not_run").inc(len(released))
            STUCK_ACTIONS.labels("outcome_unknown").inc(unknown)
            log.warning("stuck_actions_found", not_run=len(released), outcome_unknown=unknown)
        return StuckResult(len(released), unknown)


class ExpireActions:
    """The `expire_actions` job body: pending actions past their expiry become expired."""

    def __init__(
        self, uow_factory: Callable[[], UnitOfWork], ids: IdGenerator, clock: Clock
    ) -> None:
        self._uow_factory = uow_factory
        self._ids = ids
        self._clock = clock

    async def __call__(self) -> int:
        now = self._clock.now()
        expired = 0
        async with self._uow_factory() as uow:
            for rec in await uow.actions.due(now, DUE_BATCH):
                ctx = RequestContext(
                    correlation_id=f"expire:{rec.id}", user_id=rec.user_id, caller="system"
                )
                await _finish(
                    uow,
                    self._ids,
                    now,
                    ctx,
                    _apply(rec, _domain(rec).transition(ActionEvent.EXPIRE, now)),
                    "expired",
                )
                expired += 1
            await uow.commit()
        return expired


async def _finish(
    uow: UnitOfWork,
    ids: IdGenerator,
    now: datetime,
    ctx: RequestContext,
    rec: ActionRecord,
    status: str,
) -> None:
    """Store the new state and queue connector.action.decided (same transaction)."""
    await uow.actions.update(rec)
    app_id = rec.tool.split("__", 1)[0]
    await uow.outbox.enqueue(
        events.action_decided(
            event_id=ids.new(),
            now=now,
            correlation_id=ctx.correlation_id or None,
            user_id=rec.user_id,
            action_id=rec.id,
            app_id=app_id,
            tool=rec.tool,
            status=status,
        )  # fmt: skip
    )


class ApproveAction:
    """Allow: re-check everything, run the stored call once with the write headers, store the outcome."""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        cipher: SecretCipher,
        ids: IdGenerator,
        clock: Clock,
        catalog: Catalog,
        deleted_users: DeletedUsers,
        plan_gate: PlanGate,
        tools: Any,  # CallTool: the shared admission, schema check and remote call
        counter: WriteCounter,
        views: ActionViews,
        audit: AuditSink,
        metrics: Metrics,
    ) -> None:
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._ids = ids
        self._clock = clock
        self._catalog = catalog
        self._deleted_users = deleted_users
        self._plan_gate = plan_gate
        self._tools = tools
        self._counter = counter
        self._views = views
        self._audit = audit
        self._metrics = metrics

    async def __call__(self, ctx: RequestContext, action_id: UUID) -> ActionView:
        user_id = ctx.user_id
        if user_id is None:
            raise ActionNotFound("no such action")
        started = self._tools.now()
        await self._deleted_users.ensure_active(user_id)

        # 1. Look and check, without holding a lock (it may fetch the app's tool list).
        async with self._uow_factory() as uow:
            rec = await uow.actions.get(action_id)
        if rec is None or rec.user_id != user_id:
            raise ActionNotFound("no such action")
        now = self._clock.now()
        if rec.status is not ActionStatus.PENDING:
            raise ActionNotPending(f"action is {rec.status.value}")
        if _domain(rec).is_expired(now):
            await self._expire(ctx, action_id)
            raise ActionExpired("the action expired before it was decided")
        app_id, remote = self._catalog.split(rec.tool)
        app = self._catalog.app(app_id)
        spec = app.tools.get(remote)
        if spec is None or spec.risk is not Risk.WRITE or not app.enabled:
            raise ToolNotAllowed("this tool is no longer available for actions")
        limits = await self._plan_gate.for_calls(user_id)
        if not can_write(limits):
            raise WriteNotInPlan("your plan does not include actions in connected apps")
        conn = await self._live_connection(user_id, rec.connection_id, app_id)
        args = json.loads(self._cipher.decrypt(rec.args, aad_action_args(rec.id, user_id)))
        try:
            await self._tools.validate(conn, app, remote, args, started)
        except InvalidArgs:
            raise ActionStale("the app no longer accepts these arguments") from None

        # 2. Decide, under the row lock: only one approval of an action gets past here.
        cap = limits.connector_writes_per_day
        reserved = False
        async with self._uow_factory() as uow:
            locked = await uow.actions.get(action_id, for_update=True)
            if locked is None or locked.status is not ActionStatus.PENDING:
                raise ActionNotPending(f"action is {locked.status.value if locked else 'gone'}")
            if _domain(locked).is_expired(self._clock.now()):
                raise ActionExpired("the action expired before it was decided")
            await self._counter.reserve(
                user_id, cap
            )  # WriteLimitReached when the day's slots are gone
            reserved = True
            try:
                approved = _apply(
                    locked, _domain(locked).transition(ActionEvent.APPROVE, self._clock.now())
                )
                await uow.actions.update(approved)
                await uow.commit()
            except BaseException:
                await self._counter.release(
                    user_id, cap
                )  # the slot goes back if the approval was not stored
                raise

        # 3. Run it once.
        counted = False
        status, error_code, result_text = ActionStatus.DONE, None, ""
        result_url: str | None = None
        try:
            async with self._tools.admission(user_id):
                approved = await self._mark_call_started(
                    approved
                )  # committed before anything is sent
                result = await self._tools.call_remote(
                    conn, app, remote, args, started, purpose="write"
                )
            if result.is_error:
                status, error_code = ActionStatus.FAILED, "TOOL_ERROR"
            else:
                result_text, _truncated, _total = truncate_text(
                    flatten_content(result.parts), self._tools.result_max
                )
                result_url = _first_url(result_text, app)
                counted = True
        except OutcomeUnknown:
            status, error_code, counted = (
                ActionStatus.FAILED,
                "OUTCOME_UNKNOWN",
                True,
            )  # it may have happened: it counts
        except ConnectorError as exc:
            status, error_code = ActionStatus.FAILED, exc.code
        except Exception as exc:  # never leave an approved action without an outcome
            log.error("action_run_crashed", error=type(exc).__name__)
            status, error_code, counted = ActionStatus.FAILED, "OUTCOME_UNKNOWN", True
        if reserved and not counted:
            await self._counter.release(user_id, cap)

        # 4. Store the outcome, and tell the world.
        finished_at = self._clock.now()
        domain = _domain(approved).transition(
            ActionEvent.RUN_OK if status is ActionStatus.DONE else ActionEvent.RUN_FAILED,
            finished_at,
            error_code,
        )
        final = replace(
            _apply(approved, domain),
            result=self._cipher.encrypt(result_text.encode(), aad_action_result(rec.id, user_id)) if status is ActionStatus.DONE else None,
            result_url=result_url,
        )  # fmt: skip
        async with self._uow_factory() as uow:
            await _finish(uow, self._ids, finished_at, ctx, final, status.value)
            await uow.commit()
        self._record(rec, app_id, conn.id, status, error_code, started, len(result_text))
        return self._views.view(final)

    async def _mark_call_started(self, approved: ActionRecord) -> ActionRecord:
        """Its own short transaction: if the process dies after this, the stuck-actions job knows the request may have left."""
        marked = replace(approved, call_started_at=self._clock.now())
        async with self._uow_factory() as uow:
            await uow.actions.update(marked)
            await uow.commit()
        return marked

    async def _live_connection(
        self, user_id: UUID, connection_id: UUID, app_id: str
    ) -> ConnectionRecord:
        async with self._uow_factory() as uow:
            conn = await uow.connections.get_live(user_id, app_id)
        if conn is None or conn.id != connection_id:
            raise NotConnected("this app is not connected")
        if conn.status is ConnStatus.NEEDS_REAUTH:
            raise NeedsReauth("this connection needs to be reconnected")
        return conn

    async def _expire(self, ctx: RequestContext, action_id: UUID) -> None:
        now = self._clock.now()
        async with self._uow_factory() as uow:
            rec = await uow.actions.get(action_id, for_update=True)
            if rec is not None and rec.status is ActionStatus.PENDING:
                await _finish(
                    uow,
                    self._ids,
                    now,
                    ctx,
                    _apply(rec, _domain(rec).transition(ActionEvent.EXPIRE, now)),
                    "expired",
                )
                await uow.commit()

    def _record(
        self,
        rec: ActionRecord,
        app_id: str,
        conn_id: UUID,
        status: ActionStatus,
        code: str | None,
        started: float,
        chars: int,
    ) -> None:
        seconds = self._tools.now() - started
        shown = "ok" if status is ActionStatus.DONE else (code or "INTERNAL")
        self._metrics.tool_call(app_id, rec.tool, shown, seconds)
        self._audit.record(
            ToolCallRecord(
                id=self._ids.new(),
                at=self._clock.now(),
                user_id=rec.user_id,
                connection_id=conn_id,
                app_id=app_id,
                tool=rec.tool,
                risk="write",
                status=shown,
                latency_ms=int(seconds * 1000),
                result_chars=chars if status is ActionStatus.DONE else None,
                truncated=False,
                request_message_id=rec.request_message_id,
                trace_id=None,
            )  # fmt: skip
        )


def _first_url(text: str, app: AppSpec) -> str | None:
    """The first https link in the result that is on one of the app's own hosts (never a link to anywhere else)."""
    for match in URL.finditer(text):
        url = match.group(0).rstrip(".,;:")
        if host_allowed(url, app.allowed_hosts):
            return url
    return None
