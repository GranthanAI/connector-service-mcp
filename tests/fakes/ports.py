"""In-memory implementations of the repository, unit-of-work, cache, lock, limiter and state-store ports.

They behave like the real adapters in the ways later unit tests rely on (tests/unit/app/test_fakes_parity.py runs
the same scenarios against both): one live connection per (user, app) raising AlreadyConnected, single-use OAuth
state, a unit of work that keeps its changes only on commit, generation-based tool caches, token-checked locks.
"""

import asyncio
import copy
import hashlib
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from types import TracebackType
from typing import Any, Self
from uuid import UUID

from connector.connections.domain import ConnStatus
from connector.connectors.domain import AppSpec
from connector.oauth.domain.tokens import TokenSet
from connector.platform.errors import (
    AlreadyConnected,
    AppNotSupported,
    BillingUnavailable,
    DecryptError,
)
from connector.platform.events import OutboxEvent
from connector.platform.kafka.codec import EventCodec
from connector.platform.limits import PlanLimits
from connector.platform.records import (
    AccountLabel,
    ActionRecord,
    AuthServerMeta,
    ConnectionEventRecord,
    ConnectionRecord,
    CredentialRecord,
    DeletedUserRecord,
    ExposedTool,
    IdemBegin,
    IdemInProgress,
    IdemMismatch,
    IdemNew,
    IdemReplay,
    JobRecord,
    JobStatus,
    OAuthClient,
    OAuthClientRecord,
    OAuthStatePayload,
    OutboxRecord,
    OutboxRow,
    RateDecision,
    RemoteTool,
    Sealed,
    ToolCallRecord,
)
from tests.support.clock import FrozenClock


@dataclass
class FakeState:
    connections: dict[UUID, ConnectionRecord] = field(default_factory=dict)
    credentials: dict[UUID, CredentialRecord] = field(default_factory=dict)
    oauth_clients: dict[tuple[str, str], OAuthClientRecord] = field(default_factory=dict)
    events: list[ConnectionEventRecord] = field(default_factory=list)
    actions: dict[UUID, ActionRecord] = field(default_factory=dict)
    outbox: list[tuple[int, OutboxRecord, datetime | None]] = field(default_factory=list)
    outbox_seq: int = 0
    inbox: set[tuple[str, str]] = field(default_factory=set)
    idempotency: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    jobs: dict[int, JobRecord] = field(default_factory=dict)
    job_seq: int = 0
    tool_calls: list[ToolCallRecord] = field(default_factory=list)
    deleted: dict[UUID, DeletedUserRecord] = field(default_factory=dict)


class FakeConnectionRepo:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def get(self, conn_id: UUID, *, for_update: bool = False) -> ConnectionRecord | None:
        return self._s.connections.get(conn_id)

    async def get_live(self, user_id: UUID, app_id: str) -> ConnectionRecord | None:
        for c in self._s.connections.values():
            if c.user_id == user_id and c.app_id == app_id and c.status is not ConnStatus.REVOKED:
                return c
        return None

    async def list_for_user(self, user_id: UUID, *, live_only: bool) -> list[ConnectionRecord]:
        rows = [
            c
            for c in self._s.connections.values()
            if c.user_id == user_id and (not live_only or c.status is not ConnStatus.REVOKED)
        ]
        return sorted(rows, key=lambda c: (c.created_at, c.id))

    async def insert(self, rec: ConnectionRecord) -> None:
        if rec.status is not ConnStatus.REVOKED and await self.get_live(rec.user_id, rec.app_id):
            raise AlreadyConnected("a live connection to this app already exists")
        self._s.connections[rec.id] = rec

    async def update_status(self, conn_id: UUID, status: ConnStatus, at: datetime) -> None:
        c = self._s.connections[conn_id]
        self._s.connections[conn_id] = replace(
            c,
            status=status,
            needs_reauth_since=at if status is ConnStatus.NEEDS_REAUTH else None,
            revoked_at=at if status is ConnStatus.REVOKED else None,
        )

    async def update_account(
        self, conn_id: UUID, label: str | None, ref: str | None, scopes: str | None
    ) -> None:
        c = self._s.connections[conn_id]
        self._s.connections[conn_id] = replace(
            c, account_label=label, account_ref=ref, scopes=scopes
        )

    async def touch(self, conn_ids: Sequence[UUID], at: datetime) -> None:
        for cid in conn_ids:
            if cid in self._s.connections:
                self._s.connections[cid] = replace(self._s.connections[cid], last_used_at=at)

    async def update_grant(
        self, conn_id: UUID, oauth_client_id: str | None, first_authorized_at: datetime
    ) -> None:
        c = self._s.connections[conn_id]
        self._s.connections[conn_id] = replace(
            c, oauth_client_id=oauth_client_id, first_authorized_at=first_authorized_at
        )

    async def refresh_candidates(
        self, *, used_since: datetime, expiring_before: datetime, idle_before: datetime, limit: int
    ) -> list[ConnectionRecord]:
        found = []
        for c in self._s.connections.values():
            cred = self._s.credentials.get(c.id)
            if c.status is not ConnStatus.ACTIVE or cred is None or cred.refresh_token is None:
                continue
            soon = (
                c.last_used_at is not None
                and c.last_used_at >= used_since
                and cred.expires_at is not None
                and cred.expires_at <= expiring_before
            )
            if soon or cred.updated_at <= idle_before:
                found.append((cred.updated_at, c.id, c))
        return [c for _, _, c in sorted(found, key=lambda t: (t[0], t[1]))[:limit]]


class FakeCredentialRepo:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def get(self, conn_id: UUID, *, for_update: bool = False) -> CredentialRecord | None:
        return self._s.credentials.get(conn_id)

    async def upsert(self, rec: CredentialRecord) -> None:
        self._s.credentials[rec.connection_id] = rec

    async def delete(self, conn_id: UUID) -> None:
        self._s.credentials.pop(conn_id, None)

    async def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[CredentialRecord]]:
        last: UUID | None = None
        while True:
            rows = sorted(
                (
                    c
                    for c in self._s.credentials.values()
                    if c.key_id == key_id and (last is None or c.connection_id > last)
                ),
                key=lambda c: c.connection_id,
            )[:batch]
            if not rows:
                return
            yield rows
            last = rows[-1].connection_id


class FakeOAuthClientRepo:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def get(self, app_id: str) -> OAuthClientRecord | None:
        for (app, _), rec in self._s.oauth_clients.items():
            if app == app_id and rec.is_current:
                return rec
        return None

    async def get_by_id(self, app_id: str, client_id: str) -> OAuthClientRecord | None:
        return self._s.oauth_clients.get((app_id, client_id))

    async def list_for_app(self, app_id: str) -> list[OAuthClientRecord]:
        rows = [r for (app, _), r in self._s.oauth_clients.items() if app == app_id]
        return sorted(rows, key=lambda r: r.registered_at)

    async def upsert(self, rec: OAuthClientRecord) -> None:
        if rec.is_current:
            for key, other in list(self._s.oauth_clients.items()):
                if key[0] == rec.app_id and key[1] != rec.client_id:
                    self._s.oauth_clients[key] = replace(other, is_current=False)
        self._s.oauth_clients[(rec.app_id, rec.client_id)] = rec

    async def set_current(self, app_id: str, client_id: str) -> None:
        for key, other in list(self._s.oauth_clients.items()):
            if key[0] == app_id:
                self._s.oauth_clients[key] = replace(other, is_current=key[1] == client_id)

    async def mark_broken(self, app_id: str, client_id: str, at: datetime) -> None:
        rec = self._s.oauth_clients[(app_id, client_id)]
        self._s.oauth_clients[(app_id, client_id)] = replace(rec, broken_at=at)

    async def iter_by_key(self, key_id: str, batch: int) -> AsyncIterator[list[OAuthClientRecord]]:
        rows = sorted(
            (
                c
                for c in self._s.oauth_clients.values()
                if c.client_secret and c.client_secret.key_id == key_id
            ),
            key=lambda c: (c.app_id, c.client_id),
        )
        for i in range(0, len(rows), batch):
            yield rows[i : i + batch]


class FakeConnectionEventRepo:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def insert(self, rec: ConnectionEventRecord) -> None:
        self._s.events.append(rec)

    async def strip_labels(self, user_id: UUID) -> None:
        self._s.events = [
            replace(
                e,
                details={
                    k: v for k, v in e.details.items() if k not in ("account_label", "account_ref")
                },
            )
            if e.user_id == user_id
            else e
            for e in self._s.events
        ]

    async def list_for_connection(self, conn_id: UUID, limit: int) -> list[ConnectionEventRecord]:
        rows = [e for e in self._s.events if e.connection_id == conn_id]
        return sorted(rows, key=lambda e: (e.at, e.id), reverse=True)[:limit]


class FakeActionRepo:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def insert(self, rec: ActionRecord) -> None:
        self._s.actions[rec.id] = rec

    async def get(self, action_id: UUID, *, for_update: bool = False) -> ActionRecord | None:
        return self._s.actions.get(action_id)

    async def update(self, rec: ActionRecord) -> None:
        self._s.actions[rec.id] = rec

    async def pending_for_message(
        self, user_id: UUID, request_message_id: str
    ) -> ActionRecord | None:
        for a in self._s.actions.values():
            if (
                a.user_id == user_id
                and a.request_message_id == request_message_id
                and a.status.value == "pending"
            ):
                return a
        return None

    async def due(self, now: datetime, limit: int) -> list[ActionRecord]:
        rows = [
            a
            for a in self._s.actions.values()
            if a.status.value == "pending" and a.expires_at < now
        ]
        return sorted(rows, key=lambda a: a.expires_at)[:limit]

    async def stuck(self, before: datetime, limit: int) -> list[ActionRecord]:
        rows = [
            a
            for a in self._s.actions.values()
            if a.status.value == "approved" and a.decided_at is not None and a.decided_at < before
        ]
        return sorted(rows, key=lambda a: a.decided_at)[:limit]  # type: ignore[arg-type,return-value]

    async def writes_since(self, user_id: UUID, since: datetime) -> int:
        return sum(
            1
            for a in self._s.actions.values()
            if a.user_id == user_id
            and a.decided_at is not None
            and a.decided_at >= since
            and (
                a.status.value == "done"
                or (a.status.value == "failed" and a.error_code == "OUTCOME_UNKNOWN")
            )
        )

    async def delete_for_user(self, user_id: UUID) -> int:
        doomed = [k for k, a in self._s.actions.items() if a.user_id == user_id]
        for k in doomed:
            del self._s.actions[k]
        return len(doomed)


class FakeOutbox:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def enqueue(self, event: OutboxEvent) -> None:
        await self.add(EventCodec().encode(event))

    async def add(self, rec: OutboxRecord) -> None:
        self._s.outbox_seq += 1
        self._s.outbox.append((self._s.outbox_seq, rec, None))

    async def fetch_unpublished(self, limit: int) -> list[OutboxRow]:
        return [OutboxRow(i, r) for i, r, published in self._s.outbox if published is None][:limit]

    async def mark_published(self, ids: Sequence[int], at: datetime) -> None:
        self._s.outbox = [(i, r, at if i in ids else p) for i, r, p in self._s.outbox]


class FakeInbox:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def seen(self, consumer: str, event_id: str) -> bool:
        return (consumer, event_id) in self._s.inbox

    async def claim(self, consumer: str, event_id: str) -> bool:
        if (consumer, event_id) in self._s.inbox:
            return False
        self._s.inbox.add((consumer, event_id))
        return True


class FakeIdempotency:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def delete_for_user(self, user_id: UUID) -> int:
        doomed = [k for k in self._s.idempotency if k[0].startswith(f"{user_id}:")]
        for k in doomed:
            del self._s.idempotency[k]
        return len(doomed)

    async def begin(
        self,
        scope: str,
        key: str,
        request_hash: str,
        now: datetime,
        lock_seconds: int,
        ttl_seconds: int = 86400,
    ) -> IdemBegin:
        row = self._s.idempotency.get((scope, key))
        locked_until = now + timedelta(seconds=lock_seconds)
        if row is None:
            self._s.idempotency[(scope, key)] = {
                "hash": request_hash, "status": None, "response": None, "locked_until": locked_until, "created_at": now,
            }  # fmt: skip
            return IdemNew()
        if row["created_at"] <= now - timedelta(seconds=ttl_seconds):
            row.update(
                hash=request_hash,
                status=None,
                response=None,
                locked_until=locked_until,
                created_at=now,
            )
            return IdemNew()
        if row["hash"] != request_hash:
            return IdemMismatch()
        if row["status"] is not None:
            return IdemReplay(row["status"], row["response"] or {})
        if row["locked_until"] is not None and row["locked_until"] > now:
            return IdemInProgress()
        row["locked_until"] = locked_until
        return IdemNew()

    async def complete(
        self, scope: str, key: str, status_code: int, response: Mapping[str, Any]
    ) -> None:
        row = self._s.idempotency[(scope, key)]
        row.update(status=status_code, response=dict(response), locked_until=None)

    async def release(self, scope: str, key: str, *, force: bool = False) -> None:
        row = self._s.idempotency.get((scope, key))
        if row is not None and (force or row["status"] is None):
            del self._s.idempotency[(scope, key)]

    async def delete_older_than(self, cutoff: datetime) -> int:
        old = [k for k, v in self._s.idempotency.items() if v["created_at"] < cutoff]
        for k in old:
            del self._s.idempotency[k]
        return len(old)


class FakeJobs:
    def __init__(self, s: FakeState) -> None:
        self._s = s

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
        if dedupe_key is not None and any(
            j.dedupe_key == dedupe_key for j in self._s.jobs.values()
        ):
            return False
        self._s.job_seq += 1
        self._s.jobs[self._s.job_seq] = JobRecord(
            id=self._s.job_seq, kind=kind, payload=dict(payload), run_at=run_at, status=JobStatus.QUEUED,
            attempts=0, max_attempts=max_attempts, dedupe_key=dedupe_key, payload_sealed=payload_sealed,
        )  # fmt: skip
        return True

    async def claim(
        self, limit: int, now: datetime, lock_seconds: int, kinds: Sequence[str] | None = None
    ) -> list[JobRecord]:
        due = sorted(
            (
                j
                for j in self._s.jobs.values()
                if (kinds is None or j.kind in kinds)
                and (j.status is JobStatus.QUEUED and j.run_at <= now)
                or (
                    j.status is JobStatus.RUNNING
                    and j.locked_until is not None
                    and j.locked_until < now
                )
            ),
            key=lambda j: (j.run_at, j.id),
        )[:limit]
        claimed = []
        for j in due:
            j2 = replace(
                j,
                status=JobStatus.RUNNING,
                attempts=j.attempts + 1,
                locked_until=now + timedelta(seconds=lock_seconds),
            )
            self._s.jobs[j.id] = j2
            claimed.append(j2)
        return claimed

    async def complete(self, job_id: int) -> None:
        self._s.jobs[job_id] = replace(
            self._s.jobs[job_id], status=JobStatus.DONE, locked_until=None
        )

    async def retry_or_die(self, job_id: int, error: str, retry_at: datetime) -> None:
        j = self._s.jobs[job_id]
        if j.attempts >= j.max_attempts:
            self._s.jobs[job_id] = replace(
                j, status=JobStatus.DEAD, locked_until=None, last_error=error[:500]
            )
        else:
            self._s.jobs[job_id] = replace(
                j,
                status=JobStatus.QUEUED,
                run_at=retry_at,
                locked_until=None,
                last_error=error[:500],
            )

    async def clear_payload(self, job_id: int) -> None:
        self._s.jobs[job_id] = replace(self._s.jobs[job_id], payload={}, payload_sealed=None)


class FakeToolCalls:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def insert_many(self, rows: Sequence[ToolCallRecord]) -> None:
        self._s.tool_calls.extend(rows)


class FakeDeletedUsers:
    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def tombstone(self, user_id: UUID, event_id: str, at: datetime) -> bool:
        if user_id in self._s.deleted:
            return False
        self._s.deleted[user_id] = DeletedUserRecord(user_id, event_id, at)
        return True

    async def get(self, user_id: UUID) -> DeletedUserRecord | None:
        return self._s.deleted.get(user_id)

    async def mark_purged(self, user_id: UUID, at: datetime) -> None:
        self._s.deleted[user_id] = replace(self._s.deleted[user_id], purged_at=at)

    async def needing_sweep(self, limit: int) -> list[UUID]:
        out = []
        for uid, rec in sorted(self._s.deleted.items(), key=lambda kv: (kv[1].deleted_at, kv[0])):
            live = any(
                c.user_id == uid and c.status is not ConnStatus.REVOKED
                for c in self._s.connections.values()
            )
            creds = any(
                self._s.connections[c].user_id == uid
                for c in self._s.credentials
                if c in self._s.connections
            )
            audit = any(t.user_id == uid for t in self._s.tool_calls)
            if rec.purged_at is None or live or creds or audit:
                out.append(uid)
        return out[:limit]


class FakeMaintenance:
    """Only what the purge needs. The housekeeping scans are covered by the integration tests on Postgres."""

    def __init__(self, s: FakeState) -> None:
        self._s = s

    async def null_tool_call_user(self, user_id: UUID, limit: int) -> int:
        n = 0
        for i, row in enumerate(self._s.tool_calls):
            if row.user_id == user_id and n < limit:
                self._s.tool_calls[i] = replace(row, user_id=None)
                n += 1
        return n

    def __getattr__(self, name: str) -> Any:
        raise NotImplementedError(f"FakeMaintenance.{name}: use the Postgres integration tests")


class FakeDeletedUserCache:
    def __init__(self) -> None:
        self.values: dict[UUID, bool] = {}
        self.down = False  # like Valkey being unreachable: reads give None, writes are skipped

    async def get(self, user_id: UUID) -> bool | None:
        return None if self.down else self.values.get(user_id)

    async def put(self, user_id: UUID, deleted: bool) -> None:
        if not self.down:
            self.values[user_id] = deleted


class FakeWriteCountStore:
    """The day's reserved write slots in memory; `down` makes it answer "unavailable" like Valkey being unreachable."""

    def __init__(self) -> None:
        self.counts: dict[tuple[UUID, Any], int] = {}
        self.down = False

    async def get(self, user_id: UUID, day: Any) -> int | None:
        return None if self.down else self.counts.get((user_id, day))

    async def seed(self, user_id: UUID, day: Any, value: int) -> None:
        if not self.down:
            self.counts.setdefault((user_id, day), value)

    async def reserve(self, user_id: UUID, day: Any, cap: int) -> bool | None:
        if self.down:
            return None
        n = self.counts.get((user_id, day), 0) + 1
        if n > cap:
            return False
        self.counts[(user_id, day)] = n
        return True

    async def release(self, user_id: UUID, day: Any) -> None:
        if not self.down:
            self.counts[(user_id, day)] = max(self.counts.get((user_id, day), 0) - 1, 0)


class FakeUnitOfWork:
    """Works on a copy of the store; the copy replaces the store only on commit()."""

    def __init__(self, store: FakeState) -> None:
        self._store = store
        self._work: FakeState | None = None

    async def __aenter__(self) -> Self:
        self._work = copy.deepcopy(self._store)
        s = self._work
        self.connections = FakeConnectionRepo(s)
        self.credentials = FakeCredentialRepo(s)
        self.oauth_clients = FakeOAuthClientRepo(s)
        self.conn_events = FakeConnectionEventRepo(s)
        self.actions = FakeActionRepo(s)
        self.outbox = FakeOutbox(s)
        self.inbox = FakeInbox(s)
        self.idempotency = FakeIdempotency(s)
        self.jobs = FakeJobs(s)
        self.tool_calls = FakeToolCalls(s)
        self.deleted_users = FakeDeletedUsers(s)
        self.maintenance = FakeMaintenance(s)
        return self

    async def commit(self) -> None:
        assert self._work is not None
        for name in FakeState.__dataclass_fields__:
            setattr(self._store, name, getattr(self._work, name))

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._work = None


def make_uow_factory(store: FakeState) -> Any:
    return lambda: FakeUnitOfWork(store)


class FakeOAuthStateStore:
    """Single use (like GETDEL) and expiring, measured by a FrozenClock."""

    def __init__(self, clock: FrozenClock) -> None:
        self._clock = clock
        self._items: dict[str, tuple[OAuthStatePayload, datetime]] = {}

    async def put(self, digest: str, payload: OAuthStatePayload, ttl_s: int) -> None:
        self._items[digest] = (payload, self._clock.now() + timedelta(seconds=ttl_s))

    async def take(self, digest: str) -> OAuthStatePayload | None:
        item = self._items.pop(digest, None)
        if item is None or item[1] <= self._clock.now():
            return None
        return item[0]


class FakeToolCache:
    def __init__(self) -> None:
        self._gen: dict[UUID, int] = {}
        self._user: dict[tuple[UUID, int], list[ExposedTool]] = {}
        self._remote: dict[tuple[UUID, str], list[RemoteTool]] = {}

    async def generation(self, user_id: UUID) -> int:
        return self._gen.get(user_id, 0)

    async def get_user_tools(self, user_id: UUID) -> list[ExposedTool] | None:
        return self._user.get((user_id, self._gen.get(user_id, 0)))

    async def set_user_tools(
        self, user_id: UUID, tools: list[ExposedTool], ttl_s: int, *, generation: int | None = None
    ) -> None:
        gen = self._gen.get(user_id, 0) if generation is None else generation
        self._user[(user_id, gen)] = list(tools)

    async def get_remote_tools(
        self, conn_id: UUID, catalog_version: str
    ) -> list[RemoteTool] | None:
        return self._remote.get((conn_id, catalog_version))

    async def set_remote_tools(
        self, conn_id: UUID, catalog_version: str, tools: list[RemoteTool]
    ) -> None:
        self._remote[(conn_id, catalog_version)] = list(tools)

    async def bump_user_generation(self, user_id: UUID) -> None:
        self._gen[user_id] = self._gen.get(user_id, 0) + 1


class FakeLock:
    """One holder per key; a second caller waits up to wait_ms, then gets False."""

    def __init__(self) -> None:
        self._held: set[str] = set()

    @asynccontextmanager
    async def hold(self, key: str, ttl_ms: int, wait_ms: int) -> AsyncIterator[bool]:
        waited = 0.0
        while key in self._held and waited < wait_ms:
            await asyncio.sleep(0.005)
            waited += 5
        got = key not in self._held
        if got:
            self._held.add(key)
        try:
            yield got
        finally:
            if got:
                self._held.discard(key)


class FakeRateLimiter:
    """`limits[bucket]` calls are allowed per key, then refused with retry_after_s=1."""

    def __init__(self, limits: Mapping[str, int] | None = None) -> None:
        self._limits = dict(limits or {})
        self._used: dict[tuple[str, str], int] = {}

    async def take(self, bucket: str, key: str) -> RateDecision:
        used = self._used.get((bucket, key), 0)
        if used >= self._limits.get(bucket, 10**9):
            return RateDecision(False, 1.0)
        self._used[(bucket, key)] = used + 1
        return RateDecision(True)


class FakeConcurrencyLimiter:
    def __init__(self) -> None:
        self._open: dict[str, int] = {}

    @asynccontextmanager
    async def slot(self, key: str, limit: int, ttl_ms: int) -> AsyncIterator[bool]:
        got = self._open.get(key, 0) < limit
        if got:
            self._open[key] = self._open.get(key, 0) + 1
        try:
            yield got
        finally:
            if got:
                self._open[key] -= 1


class FakeCipher:
    """Not secure: seals as sha256(aad)[:8] + plaintext, so a wrong AAD or key id fails like the real cipher."""

    def __init__(self, key_id: str = "fake1") -> None:
        self._key_id = key_id

    def current_key_id(self) -> str:
        return self._key_id

    def encrypt(self, plaintext: bytes, aad: bytes) -> Sealed:
        return Sealed(self._key_id, hashlib.sha256(aad).digest()[:8] + plaintext)

    def decrypt(self, sealed: Sealed, aad: bytes) -> bytes:
        if sealed.key_id != self._key_id or sealed.blob[:8] != hashlib.sha256(aad).digest()[:8]:
            raise DecryptError("cannot decrypt")
        return sealed.blob[8:]


class FakeLimitsCache:
    """Fresh limits (60 s in production) and last-known limits (24 h); the test controls expiry with expire_fresh()."""

    def __init__(self) -> None:
        self._fresh: dict[UUID, PlanLimits] = {}
        self._last: dict[UUID, PlanLimits] = {}

    async def get(self, user_id: UUID) -> PlanLimits | None:
        return self._fresh.get(user_id)

    async def get_last(self, user_id: UUID) -> PlanLimits | None:
        return self._last.get(user_id)

    async def put(self, user_id: UUID, limits: PlanLimits) -> None:
        self._fresh[user_id] = limits
        self._last[user_id] = limits

    def expire_fresh(self) -> None:
        self._fresh.clear()


class FakeEntitlements:
    """Answers with `limits`, or raises BillingUnavailable while `down` is set. Counts calls."""

    def __init__(self, limits: PlanLimits | None = None) -> None:
        self.limits = limits or PlanLimits(1, 0)
        self.down = False
        self.calls = 0

    async def limits_for(self, user_id: UUID) -> PlanLimits:
        self.calls += 1
        if self.down:
            raise BillingUnavailable("billing is down")
        return self.limits


class FakeClients:
    def __init__(self, configured: bool = True) -> None:
        self.configured = configured
        self.gone: set[str] = set()  # client ids that are no longer usable

    def is_configured(self, app: AppSpec) -> bool:
        return self.configured

    async def client_for(self, app: AppSpec) -> OAuthClient:
        if not self.configured:
            raise AppNotSupported("this app is not configured")
        return OAuthClient(app.app_id, "fake-client-id", "fake-client-secret")

    async def client_by_id(self, app: AppSpec, client_id: str | None) -> OAuthClient | None:
        if not self.configured or client_id in self.gone:
            return None
        return OAuthClient(app.app_id, client_id or "fake-client-id", "fake-client-secret")


class FakeDiscovery:
    def __init__(self) -> None:
        self.calls = 0

    async def discover(self, app: AppSpec) -> AuthServerMeta:
        self.calls += 1
        return AuthServerMeta(
            issuer="https://auth.example",
            authorization_endpoint=app.authorize_url or "https://auth.example/authorize",
            token_endpoint=app.token_url or "https://auth.example/token",
        )

    def authorize_params(self, app: AppSpec, meta: AuthServerMeta) -> dict[str, str]:
        from connector.connectors.auth_kinds import DICT

        return DICT[app.auth](None).authorize_params(app, meta)  # type: ignore[no-any-return]


class FakeTokenEndpoint:
    """exchange() returns `tokens` (or raises `fail`); records what it was called with; revoke() is recorded."""

    def __init__(self) -> None:
        self.tokens = TokenSet("gho_FAKE_ACCESS", None, None, "read:user,repo")
        self.fail: Exception | None = None
        self.exchanges: list[dict[str, str]] = []
        self.revoked: list[str] = []
        self.revoke_fail: Exception | None = None
        self.refreshes: list[dict[str, str]] = []
        self.refresh_fail: Exception | None = None
        self.refresh_expires: datetime | None = None
        self.refresh_delay: float = 0.0

    async def exchange(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, code: str, verifier: str
    ) -> TokenSet:
        self.exchanges.append({"app": app.app_id, "code": code, "verifier": verifier})
        if self.fail is not None:
            raise self.fail
        return self.tokens

    async def refresh(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, refresh_token: str
    ) -> TokenSet:
        self.refreshes.append(
            {"app": app.app_id, "client_id": client.client_id, "refresh_token": refresh_token}
        )
        if self.refresh_fail is not None:
            raise self.refresh_fail
        n = len(self.refreshes)
        return TokenSet(f"AT-{n}", f"RT-{n}", self.refresh_expires, None)

    async def revoke(
        self, app: AppSpec, client: OAuthClient, meta: AuthServerMeta, token: TokenSet
    ) -> None:
        if self.revoke_fail is not None:
            raise self.revoke_fail
        self.revoked.append(token.access_token)


class FakeAccountInfo:
    def __init__(self) -> None:
        self.result = AccountLabel("octocat", "583231")

    async def label(self, app: AppSpec, token: TokenSet) -> AccountLabel:
        return self.result


class FakeMetrics:
    def __init__(self) -> None:
        self.oauth_events: list[tuple[str, str]] = []
        self.refresh_events: list[tuple[str, str]] = []
        self.broken: list[str] = []
        self.list_events: list[str] = []
        self.calls: list[tuple[str, str, str]] = []

    def tool_call(self, app: str, tool: str, status: str, seconds: float) -> None:
        self.calls.append((app, tool, status))

    def oauth(self, app: str, result: str) -> None:
        self.oauth_events.append((app, result))

    def refresh(self, app: str, result: str) -> None:
        self.refresh_events.append((app, result))

    def client_broken(self, app: str) -> None:
        self.broken.append(app)

    def tools_list(self, cache: str, seconds: float) -> None:
        self.list_events.append(cache)


class FakeAuditSink:
    """Keeps the audit rows in memory (the real writer batches them into Postgres)."""

    def __init__(self) -> None:
        self.rows: list[ToolCallRecord] = []

    def record(self, row: ToolCallRecord) -> None:
        self.rows.append(row)
