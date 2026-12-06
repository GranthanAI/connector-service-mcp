"""The action use cases and helpers over the in-memory fakes (the full approve flow with the fake MCP server is in
tests/integration/test_write_actions.py)."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from connector.actions.domain import ActionStatus
from connector.actions.use_cases import (
    ActionViews,
    CreatePendingAction,
    DenyAction,
    ExpireActions,
    GetAction,
    WriteCounter,
    _first_url,
)
from connector.connections.domain import ConnStatus
from connector.connectors.loader import load_catalog
from connector.platform.aad import aad_action_args, aad_action_result
from connector.platform.context import RequestContext
from connector.platform.errors import (
    ActionAlreadyPending,
    ActionExpired,
    ActionNotFound,
    ActionNotPending,
    WriteLimitReached,
)
from connector.platform.limits import UNLIMITED
from connector.platform.records import ActionRecord, ConnectionRecord
from connector.platform.uuid7 import SequentialIds
from tests.fakes.ports import FakeCipher, FakeState, FakeWriteCountStore, make_uow_factory
from tests.support.clock import FrozenClock
from tests.support.containers import ROOT

NOW = datetime(2026, 12, 1, 9, tzinfo=UTC)  # 14:30 IST
CATALOG = load_catalog(ROOT / "connectors")
GITHUB = CATALOG.app("github")


class World:
    def __init__(self) -> None:
        self.state = FakeState()
        self.uow = make_uow_factory(self.state)
        self.cipher, self.clock = FakeCipher(), FrozenClock(NOW)
        self.ids = SequentialIds(7000)
        self.store = FakeWriteCountStore()
        self.counter = WriteCounter(self.store, self.uow, self.clock)
        self.create = CreatePendingAction(self.uow, self.cipher, self.ids, self.clock)  # type: ignore[arg-type]
        self.views = ActionViews(CATALOG, self.cipher)  # type: ignore[arg-type]
        self.get = GetAction(self.uow, self.views)
        self.deny = DenyAction(self.uow, self.views, self.ids, self.clock)  # type: ignore[arg-type]
        self.expire = ExpireActions(self.uow, self.ids, self.clock)  # type: ignore[arg-type]
        self.user = uuid4()
        self.conn = ConnectionRecord(uuid4(), self.user, "github", ConnStatus.ACTIVE, "v", NOW)

    def ctx(self, user: UUID | None = None) -> RequestContext:
        return RequestContext("c", user or self.user)

    async def plan(self, message: str | None = "m-1", title: str = "Bug: crash") -> ActionRecord:
        return await self.create(
            user_id=self.user, conn=self.conn, exposed_tool="github__issue_write",
            spec=GITHUB.tools["issue_write"],
            args={"owner": "o", "repo": "r", "title": title}, request_message_id=message, conversation_id="c-1",
        )  # fmt: skip


async def test_a_created_action_seals_its_arguments_and_renders_the_catalogue_summary() -> None:
    w = World()
    rec = await w.plan()
    assert rec.summary == 'Create a GitHub issue in o/r: "Bug: crash"'
    assert rec.status is ActionStatus.PENDING and rec.expires_at - rec.created_at == timedelta(
        minutes=10
    )
    plain = w.cipher.decrypt(rec.args, aad_action_args(rec.id, w.user))
    assert b'"title": "Bug: crash"' in plain
    assert w.state.actions[rec.id] == rec


async def test_one_pending_action_per_message_and_the_first_ones_id_is_reported() -> None:
    w = World()
    first = await w.plan("m-1")
    with pytest.raises(ActionAlreadyPending) as err:
        await w.plan("m-1", title="Another")
    assert err.value.extra["action_id"] == str(first.id)
    await w.plan("m-2")
    await w.plan(None)
    await w.plan(None)  # no message id: never blocked


async def test_the_view_never_has_the_arguments_and_shows_the_result_only_when_done() -> None:
    w = World()
    rec = await w.plan()
    view = await w.get(w.ctx(), rec.id)
    assert view.app_id == "github" and view.app_name == "GitHub" and view.icon == "github"
    assert view.status == "pending" and view.result_excerpt is None
    assert not hasattr(view, "args") and "crash" not in repr(view).replace(view.summary, "")
    done = ActionRecord(
        **{
            **vars(rec),
            "status": ActionStatus.DONE,
            "decided_at": NOW,
            "result": w.cipher.encrypt(("x" * 400).encode(), aad_action_result(rec.id, w.user)),
            "result_url": "https://github.com/o/r/issues/1",
        }  # fmt: skip
    )
    w.state.actions[rec.id] = done
    shown = await w.get(w.ctx(), rec.id)
    assert (
        shown.result_url == "https://github.com/o/r/issues/1" and shown.result_excerpt == "x" * 300
    )


async def test_only_the_owner_sees_an_action() -> None:
    w = World()
    rec = await w.plan()
    for use in (w.get, w.deny):
        with pytest.raises(ActionNotFound):
            await use(w.ctx(uuid4()), rec.id)
        with pytest.raises(ActionNotFound):
            await use(w.ctx(), uuid4())


async def test_deny_marks_it_denied_once_and_queues_the_decision() -> None:
    w = World()
    rec = await w.plan()
    view = await w.deny(w.ctx(), rec.id)
    assert view.status == "denied" and view.decided_at == NOW
    assert [r.event_type for _, r, _ in w.state.outbox] == ["connector.action.decided"]
    with pytest.raises(ActionNotPending):
        await w.deny(w.ctx(), rec.id)


async def test_deny_after_expiry_expires_it_and_says_so() -> None:
    w = World()
    rec = await w.plan()
    w.clock.advance(minutes=11)
    with pytest.raises(ActionExpired):
        await w.deny(w.ctx(), rec.id)
    assert w.state.actions[rec.id].status is ActionStatus.EXPIRED


async def test_the_expire_job_moves_only_pending_actions_past_their_time() -> None:
    w = World()
    old = await w.plan("m-1")
    w.clock.advance(minutes=6)
    fresh = await w.plan("m-2")
    denied = await w.plan("m-3")
    await w.deny(w.ctx(), denied.id)
    w.clock.advance(minutes=5)  # old is 11 minutes old, fresh 5
    assert await w.expire() == 1
    assert w.state.actions[old.id].status is ActionStatus.EXPIRED
    assert w.state.actions[fresh.id].status is ActionStatus.PENDING
    assert w.state.actions[denied.id].status is ActionStatus.DENIED
    assert await w.expire() == 0


# --- the day's write counter ---


async def test_reserve_takes_slots_until_the_cap_and_a_release_gives_one_back() -> None:
    w = World()
    for _ in range(3):
        await w.counter.reserve(w.user, 3)
    with pytest.raises(WriteLimitReached) as err:
        await w.counter.reserve(w.user, 3)
    assert 1 <= err.value.extra["retry_after"] <= 24 * 3600  # seconds to the next IST midnight
    await w.counter.release(w.user, 3)
    await w.counter.reserve(w.user, 3)


async def test_an_unlimited_plan_never_refuses() -> None:
    w = World()
    for _ in range(50):
        await w.counter.reserve(w.user, UNLIMITED)
    assert w.store.counts == {}


async def test_the_retry_after_points_at_ist_midnight() -> None:
    w = World()
    w.clock.advance(hours=9, minutes=29)  # 23:59 IST
    await w.counter.reserve(w.user, 1)
    with pytest.raises(WriteLimitReached) as err:
        await w.counter.reserve(w.user, 1)
    assert err.value.extra["retry_after"] == 60


async def test_a_new_day_starts_the_count_over() -> None:
    w = World()
    await w.counter.reserve(w.user, 1)
    w.clock.advance(hours=10)  # past IST midnight
    await w.counter.reserve(w.user, 1)


async def test_with_valkey_down_the_database_decides() -> None:
    w = World()
    w.store.down = True
    rec = await w.plan()
    done = ActionRecord(**{**vars(rec), "status": ActionStatus.DONE, "decided_at": NOW})
    w.state.actions[rec.id] = done
    assert await w.counter.used_today(w.user) == 1
    await w.counter.reserve(w.user, 2)  # 1 used, cap 2: allowed (and not reserved, Valkey is down)
    with pytest.raises(WriteLimitReached):
        await w.counter.reserve(w.user, 1)


async def test_a_lost_valkey_key_is_seeded_from_the_database_so_the_limit_still_holds() -> None:
    w = World()
    rec = await w.plan()
    w.state.actions[rec.id] = ActionRecord(
        **{**vars(rec), "status": ActionStatus.DONE, "decided_at": NOW}
    )
    # Valkey has no key for today (a restart): the first reserve starts from the database's one write, not from zero
    with pytest.raises(WriteLimitReached):
        await w.counter.reserve(w.user, 1)


def test_the_result_link_must_be_https_and_on_one_of_the_apps_hosts() -> None:
    text = "see http://github.com/a, https://evil.example/x and https://github.com/o/r/issues/7)."
    assert _first_url(text, GITHUB) == "https://github.com/o/r/issues/7"
    assert _first_url("https://github.com.evil.example/x", GITHUB) is None  # a look-alike host
    assert _first_url("https://user@github.com/x", GITHUB) is None
    assert _first_url("no links here", GITHUB) is None
    assert (
        _first_url("https://api.github.com/repos/o/r/issues/1.", GITHUB)
        == "https://api.github.com/repos/o/r/issues/1"
    )
