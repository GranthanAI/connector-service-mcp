"""ListUserTools and CallTool (LLD 5.3): what llm-service sees and does with a user's connected apps.

ListUserTools: the per-user list is cached under a generation counter (a connect, disconnect or status change bumps
it); concurrent misses for one user share one computation; each connected app is asked in parallel with a 4 s limit,
and one app failing drops only its tools. Only tools named in the catalogue are ever shown (an extra tool the server
offers is invisible), with the catalogue's description in place of the server's. Write tools stay hidden until Phase 9.

CallTool: ten steps, inside a total budget of TOOL_CALL_DEADLINE_S (12 s) that each step is given what is left of.
"""

import asyncio
import re
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import structlog

from connector.actions.use_cases import CallToolConfirm, CreatePendingAction, WriteCounter
from connector.connections.domain import ConnStatus
from connector.connections.use_cases.convert import domain_connection
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.domain import AppSpec, Catalog, Risk
from connector.oauth.use_cases.token_service import TokenService
from connector.platform.calendar import seconds_until_ist_midnight
from connector.platform.errors import (
    AppAuthError,
    CallTimeout,
    ConnectorError,
    ConnectorLimit,
    InvalidArgs,
    NeedsReauth,
    NotConnected,
    RateLimited,
    ToolFailed,
    ToolNotAllowed,
    ToolSchemaTooLarge,
    WriteLimitReached,
    WriteNotInPlan,
)
from connector.platform.limits import PlanLimits, can_write, pick_usable_connections
from connector.platform.plan_gate import PlanGate
from connector.platform.ports import (
    AppGuard,
    AuditSink,
    Clock,
    ConcurrencyLimiter,
    ConnectorAdapter,
    IdGenerator,
    Metrics,
    RateLimiter,
    ToolCache,
    UnitOfWork,
)
from connector.platform.records import (
    ConnectionRecord,
    ExposedTool,
    RemoteResult,
    RemoteTool,
    ToolCallRecord,
)
from connector.tools.domain.policy import Decision, decide_call
from connector.tools.domain.results import flatten_content, truncate_text
from connector.tools.domain.schemas import trim_schema, validate_args

log = structlog.get_logger("connector.tools")
USER_LIST_TTL_S = 300
PARTIAL_LIST_TTL_S = (
    15  # a list with an app missing because it failed to answer: asked again soon, not in 5 minutes
)
PER_APP_LIST_TIMEOUT_S = 4.0
DESCRIPTION_MAX = 300
CALLS_IN_FLIGHT = 3
ERROR_TEXT_MAX = 300


@dataclass(frozen=True)
class ToolsView:
    catalog_version: str
    tools: list[ExposedTool]


@dataclass(frozen=True)
class CallToolCommand:
    user_id: UUID
    tool: str
    args: Mapping[str, Any]
    request_message_id: str | None = None
    conversation_id: str | None = None
    trace_id: str | None = None


@dataclass(frozen=True)
class CallToolOk:
    app_id: str
    tool: str
    content: str
    truncated: bool
    result_chars: int


class ToolFetcher:
    """The tools an app's server offers for one connection: from the cache, else asked of the app."""

    def __init__(
        self,
        catalog: Catalog,
        adapters: Mapping[str, ConnectorAdapter],
        token_service: TokenService,
        tool_cache: ToolCache,
        guard: AppGuard,
    ) -> None:
        self.catalog = catalog
        self._adapters = adapters
        self._tokens = token_service
        self._cache = tool_cache
        self._guard = guard
        self._fetching: dict[UUID, asyncio.Task[list[RemoteTool]]] = {}
        self._last_good: dict[UUID, tuple[str, list[RemoteTool]]] = {}

    async def remote_tools(self, conn: ConnectionRecord, app: AppSpec) -> list[RemoteTool]:
        cached = await self._cache.get_remote_tools(conn.id, self.catalog.version)
        if cached is not None:
            return cached
        # The ask runs as its own task: when the caller's deadline passes, the ask carries on and fills the cache, so the
        # next list is served at once instead of starting cold (and timing out) again.
        task = self._fetching.get(conn.id)
        if task is None:
            task = asyncio.create_task(self._fetch(conn, app))
            self._fetching[conn.id] = task
            conn_id = conn.id
            task.add_done_callback(lambda t: self._fetch_done(conn_id, t))
        return await asyncio.shield(task)

    def last_good(self, conn: ConnectionRecord) -> list[RemoteTool] | None:
        """The last list this connection's app gave (same catalogue version), for when it does not answer in time."""
        kept = self._last_good.get(conn.id)
        return kept[1] if kept is not None and kept[0] == self.catalog.version else None

    def _fetch_done(self, conn_id: UUID, task: "asyncio.Task[list[RemoteTool]]") -> None:
        self._fetching.pop(conn_id, None)
        if not task.cancelled():
            task.exception()  # mark it retrieved: the waiter may have left already

    async def _fetch(self, conn: ConnectionRecord, app: AppSpec) -> list[RemoteTool]:
        token = await self._tokens.get_fresh_token(conn)
        adapter = self._adapters[app.adapter]
        try:
            tools = await self._guard.run(app.app_id, lambda: adapter.list_tools(app, token))
        except AppAuthError:  # one forced refresh, then once more
            token = await self._tokens.get_fresh_token(conn, force=True)
            tools = await self._guard.run(app.app_id, lambda: adapter.list_tools(app, token))
        await self._cache.set_remote_tools(conn.id, self.catalog.version, tools)
        self._last_good[conn.id] = (self.catalog.version, tools)
        return tools


_ACCOUNT_UNSAFE = re.compile(r"[^\w .@-]")


def _with_account(description: str, app_name: str, account: str | None) -> str:
    """Tell the model which account it acts for ("Connected GitHub account: octocat."), so it can build queries such as
    user:octocat. The label comes from the other app, so it is cut to a plain, short string before it reaches a prompt."""
    label = _ACCOUNT_UNSAFE.sub("", account or "").strip()[:64]
    return f"{description} Connected {app_name} account: {label}." if label else description


class ListUserTools:
    def __init__(
        self,
        fetcher: ToolFetcher,
        uow_factory: Callable[[], UnitOfWork],
        plan_gate: PlanGate,
        tool_cache: ToolCache,
        metrics: Metrics,
        max_tools: int,
        deleted_users: DeletedUsers,
    ) -> None:
        self._deleted_users = deleted_users
        self._fetcher = fetcher
        self._catalog = fetcher.catalog
        self._uow_factory = uow_factory
        self._plan_gate = plan_gate
        self._cache = tool_cache
        self._metrics = metrics
        self._max_tools = max_tools
        self._inflight: dict[UUID, asyncio.Future[list[ExposedTool]]] = {}

    async def __call__(self, user_id: UUID) -> ToolsView:
        started = time.monotonic()
        if await self._deleted_users.is_deleted(user_id):
            return ToolsView(self._catalog.version, [])
        cached = await self._cache.get_user_tools(user_id)
        if cached is not None:
            self._metrics.tools_list("hit", time.monotonic() - started)
            return ToolsView(self._catalog.version, cached)
        tools = await self._singleflight(user_id)
        self._metrics.tools_list("miss", time.monotonic() - started)
        return ToolsView(self._catalog.version, tools)

    async def _singleflight(self, user_id: UUID) -> list[ExposedTool]:
        running = self._inflight.get(user_id)
        if running is not None:
            return await asyncio.shield(running)
        future: asyncio.Future[list[ExposedTool]] = asyncio.get_running_loop().create_future()
        self._inflight[user_id] = future
        try:
            result = await self._compute(user_id)
            future.set_result(result)
            return result
        except BaseException as exc:
            future.set_exception(exc)
            future.exception()  # mark it retrieved: followers may not exist
            raise
        finally:
            self._inflight.pop(user_id, None)

    async def _compute(self, user_id: UUID) -> list[ExposedTool]:
        generation = await self._cache.generation(
            user_id
        )  # read BEFORE computing, so a bump in between wins
        async with self._uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
        limits = await self._plan_gate.for_listing(user_id)
        active = {c.id: c for c in live if c.status is ConnStatus.ACTIVE}
        usable = pick_usable_connections(limits, [domain_connection(c) for c in active.values()])
        conns = [active[c.id] for c in usable]

        writes = can_write(limits)
        results = await asyncio.gather(*(self._for_connection(c, writes) for c in conns))
        by_app = {c.app_id: tools for c, (tools, _) in zip(conns, results, strict=True)}
        ordered = self._order(by_app)[: self._max_tools]
        incomplete = any(missing for _, missing in results)
        await self._cache.set_user_tools(
            user_id,
            ordered,
            PARTIAL_LIST_TTL_S if incomplete else USER_LIST_TTL_S,
            generation=generation,
        )
        return ordered

    async def _for_connection(
        self, conn: ConnectionRecord, writes: bool = False
    ) -> tuple[list[ExposedTool], bool]:
        """(the app's tools, whether the app failed to answer). A failed app serves its last good list when there is one;
        the list is then kept only briefly so the next request asks again."""
        app = self._catalog.apps.get(conn.app_id)
        if app is None or not app.enabled:
            return [], False
        try:
            async with asyncio.timeout(PER_APP_LIST_TIMEOUT_S):
                remote = await self._fetcher.remote_tools(conn, app)
        except (ConnectorError, TimeoutError) as exc:  # this app only
            code = exc.code if isinstance(exc, ConnectorError) else "TIMEOUT"
            stale = self._fetcher.last_good(conn)
            log.warning(
                "tools_list_failed",
                app_id=app.app_id,
                code=code,
                served_last_good=stale is not None,
            )
            if stale is None:
                return [], True
            return self._expose(app, stale, writes, conn.account_label), True
        return self._expose(app, remote, writes, conn.account_label), False

    def _expose(
        self,
        app: AppSpec,
        remote: list[RemoteTool],
        writes: bool = False,
        account: str | None = None,
    ) -> list[ExposedTool]:
        offered = {t.name: t for t in remote}
        exposed: list[ExposedTool] = []
        for (
            name,
            spec,
        ) in app.tools.items():  # catalogue order; the server's extra tools are never looked at
            tool = offered.get(name)
            if tool is None or (
                spec.risk is Risk.WRITE and not writes
            ):  # write tools only for plans that allow them
                continue
            try:
                parameters = trim_schema(dict(tool.input_schema))
            except ToolSchemaTooLarge:
                log.warning("tool_schema_too_large", app_id=app.app_id, tool=name)
                continue
            exposed.append(
                ExposedTool(
                    name=self._catalog.exposed_name(app.app_id, name),
                    app_id=app.app_id,
                    description=_with_account(
                        (spec.description or tool.description)[:DESCRIPTION_MAX], app.name, account
                    ),
                    parameters=parameters,
                    when_to_use=spec.when_to_use,
                    when_not_to_use=spec.when_not_to_use,
                    user_description=spec.user_description,
                    user_selectable=spec.user_selectable,
                    risk=spec.risk.value,
                )
            )
        return exposed

    def _order(self, by_app: Mapping[str, list[ExposedTool]]) -> list[ExposedTool]:
        """Read tools first, then by catalogue order (app order, then tool order)."""
        flat = [t for app_id in self._catalog.apps if app_id in by_app for t in by_app[app_id]]
        return sorted(
            flat, key=lambda t: t.risk != Risk.READ.value
        )  # stable: keeps catalogue order inside each group


class CallTool:
    def __init__(
        self,
        fetcher: ToolFetcher,
        uow_factory: Callable[[], UnitOfWork],
        plan_gate: PlanGate,
        token_service: TokenService,
        adapters: Mapping[str, ConnectorAdapter],
        guard: AppGuard,
        rate_limiter: RateLimiter,
        concurrency: ConcurrencyLimiter,
        calls_key: Callable[[UUID], str],
        audit: AuditSink,
        metrics: Metrics,
        clock: Clock,
        ids: IdGenerator,
        deleted_users: DeletedUsers,
        *,
        create_action: CreatePendingAction,
        counter: WriteCounter,
        result_max_chars: int,
        deadline_s: float,
        mcp_timeout_s: float,
    ) -> None:
        self._fetcher = fetcher
        self._catalog = fetcher.catalog
        self._uow_factory = uow_factory
        self._plan_gate = plan_gate
        self._tokens = token_service
        self._adapters = adapters
        self._guard = guard
        self._rate_limiter = rate_limiter
        self._concurrency = concurrency
        self._calls_key = calls_key
        self._audit = audit
        self._metrics = metrics
        self._clock = clock
        self._ids = ids
        self._deleted_users = deleted_users
        self._result_max = result_max_chars
        self._deadline_s = deadline_s
        self._mcp_timeout_s = mcp_timeout_s
        self._create_action = create_action
        self._counter = counter

    @property
    def result_max(self) -> int:
        return self._result_max

    def now(self) -> float:
        return time.monotonic()

    @asynccontextmanager
    async def admission(self, user_id: UUID) -> AsyncIterator[None]:
        """The per-user rate limit and in-flight cap every tool call goes through (also the one approved write call)."""
        decision = await self._rate_limiter.take("tool_calls_user", str(user_id))
        if not decision.allowed:
            raise RateLimited("too many tool calls", retry_after=decision.retry_after_s)
        async with self._concurrency.slot(self._calls_key(user_id), CALLS_IN_FLIGHT, 20_000) as got:
            if not got:
                raise RateLimited("too many tool calls at once", retry_after=1)
            yield

    async def __call__(self, cmd: CallToolCommand) -> CallToolOk | CallToolConfirm:
        started = time.monotonic()
        status, risk = "INTERNAL", "read"
        app_id, conn_id = "", None
        chars: int | None = None
        truncated = False
        try:
            await self._deleted_users.ensure_active(cmd.user_id)
            app_id, remote = self._catalog.split(cmd.tool)  # ToolNotAllowed for an unknown name
            app = self._catalog.app(app_id)
            spec = app.tools[remote]
            risk = spec.risk.value
            if not app.enabled:
                raise ToolNotAllowed("this tool is not available")
            is_write = spec.risk is Risk.WRITE
            conn = await self._connection(cmd.user_id, app_id)
            conn_id = conn.id
            limits = await self._plan_gate.for_calls(cmd.user_id)
            await self._check_usable(cmd.user_id, conn, limits)
            if is_write and not can_write(limits):
                raise WriteNotInPlan("your plan does not include actions in connected apps")
            # what the catalogue forces is part of the arguments the user will approve (and validated with them)
            args = {**cmd.args, **spec.forced_args} if is_write else dict(cmd.args)
            await self.validate(conn, app, remote, args, started)

            decision = await self._rate_limiter.take("tool_calls_user", str(cmd.user_id))
            if not decision.allowed:
                raise RateLimited("too many tool calls", retry_after=decision.retry_after_s)
            async with self._concurrency.slot(
                self._calls_key(cmd.user_id), CALLS_IN_FLIGHT, 20_000
            ) as got:
                if not got:
                    raise RateLimited("too many tool calls at once", retry_after=1)
                if is_write:
                    verdict, reason = decide_call(
                        spec, limits, await self._counter.used_today(cmd.user_id)
                    )
                    if verdict is Decision.REFUSE:
                        if reason == "WRITE_LIMIT_REACHED":
                            raise WriteLimitReached(
                                "today's limit for actions in connected apps is used up",
                                retry_after=seconds_until_ist_midnight(self._clock.now()),
                            )
                        raise WriteNotInPlan("your plan does not include actions in connected apps")
                    action = await self._create_action(
                        user_id=cmd.user_id, conn=conn, exposed_tool=cmd.tool, spec=spec, args=args,
                        request_message_id=cmd.request_message_id, conversation_id=cmd.conversation_id,
                    )  # fmt: skip
                    status = "confirmation_required"  # nothing has happened at the app
                    return CallToolConfirm(
                        action.id, app_id, cmd.tool, action.summary, action.expires_at
                    )
                verdict, reason = decide_call(spec, limits, 0)
                if verdict is not Decision.RUN:
                    raise ToolNotAllowed(reason or "this tool is not available")
                result = await self.call_remote(conn, app, remote, args, started)

            if result.is_error:  # the app is up; the call itself failed. Not a breaker failure.
                text = flatten_content(result.parts)[:ERROR_TEXT_MAX]
                raise ToolFailed(text or "the tool reported an error")
            text, truncated, total = truncate_text(flatten_content(result.parts), self._result_max)
            if truncated:
                text += f"\n[cut: {total - len(text)} more characters]"
            chars = total
            status = "ok"
            return CallToolOk(app_id, cmd.tool, text, truncated, total)
        except ConnectorError as exc:
            status = exc.code
            raise
        finally:
            seconds = time.monotonic() - started
            self._metrics.tool_call(app_id or "unknown", cmd.tool, status, seconds)
            if app_id:
                self._audit.record(
                    ToolCallRecord(
                        id=self._ids.new(),
                        at=self._clock.now(),
                        user_id=cmd.user_id,
                        connection_id=conn_id,
                        app_id=app_id,
                        tool=cmd.tool,
                        risk=risk,
                        status=status,
                        latency_ms=int(seconds * 1000),
                        result_chars=chars,
                        truncated=truncated,
                        request_message_id=cmd.request_message_id,
                        trace_id=cmd.trace_id,
                    )
                )

    # --- steps ---

    def _left(self, started: float) -> float:
        left = self._deadline_s - (time.monotonic() - started)
        if left <= 0:
            raise CallTimeout("the tool call ran out of time")
        return left

    async def _connection(self, user_id: UUID, app_id: str) -> ConnectionRecord:
        async with self._uow_factory() as uow:
            conn = await uow.connections.get_live(user_id, app_id)
        if conn is None:
            raise NotConnected("this app is not connected")
        if conn.status is ConnStatus.NEEDS_REAUTH:
            raise NeedsReauth("this connection needs to be reconnected")
        return conn

    async def _check_usable(
        self, user_id: UUID, conn: ConnectionRecord, limits: PlanLimits
    ) -> None:
        async with self._uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
        active = [domain_connection(c) for c in live if c.status is ConnStatus.ACTIVE]
        if conn.id not in {c.id for c in pick_usable_connections(limits, active)}:
            raise ConnectorLimit("this connection is over your plan's limit")

    async def validate(
        self,
        conn: ConnectionRecord,
        app: AppSpec,
        remote: str,
        args: Mapping[str, Any],
        started: float,
    ) -> None:
        async with asyncio.timeout(min(self._left(started), 4.0)):
            tools = await self._fetcher.remote_tools(conn, app)
        tool = next((t for t in tools if t.name == remote), None)
        if tool is None:
            raise ToolNotAllowed("the app does not offer this tool")
        problems = validate_args(dict(tool.input_schema), dict(args))
        if problems:
            raise InvalidArgs("; ".join(problems))  # field paths only, never values

    async def call_remote(
        self,
        conn: ConnectionRecord,
        app: AppSpec,
        remote: str,
        args: Mapping[str, Any],
        started: float,
        purpose: str = "read",
    ) -> RemoteResult:
        adapter = self._adapters[app.adapter]
        async with asyncio.timeout(self._left(started)):
            token = await self._tokens.get_fresh_token(conn)
        try:
            timeout = min(self._mcp_timeout_s, self._left(started))
            return await self._guard.run(
                app.app_id, lambda: adapter.call_tool(app, token, remote, args, timeout, purpose)
            )
        except AppAuthError:
            # The app rejected the token we thought was fine: refresh once and retry once; a second 401 is final.
            async with asyncio.timeout(self._left(started)):
                token = await self._tokens.get_fresh_token(conn, force=True)
            try:
                timeout = min(self._mcp_timeout_s, self._left(started))
                return await self._guard.run(
                    app.app_id,
                    lambda: adapter.call_tool(app, token, remote, args, timeout, purpose),
                )
            except AppAuthError:
                await self._tokens.mark_needs_reauth(conn, "second_401")
                raise NeedsReauth("the app keeps rejecting this sign-in") from None
