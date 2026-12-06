from datetime import UTC, datetime, timedelta
from uuid import UUID

from connector.connections.domain import Connection, ConnEvent
from connector.connectors.domain import Risk, ToolSpec
from connector.platform.ids import ConnectionId, UserId
from connector.platform.limits import PlanLimits, can_connect, can_write, pick_usable_connections
from connector.tools.domain.policy import Decision, decide_call

T0 = datetime(2026, 11, 1, tzinfo=UTC)
FREE, PRO, MAX = PlanLimits(1, 0), PlanLimits(5, 20), PlanLimits(-1, -1)


def conn(n: int, age_days: int, app: str = "github") -> Connection:
    return Connection.connect(
        ConnectionId(UUID(int=n)), UserId(UUID(int=99)), app, T0 + timedelta(days=age_days)
    )


def test_can_connect() -> None:
    assert can_connect(FREE, 0) and not can_connect(FREE, 1)
    assert can_connect(PRO, 4) and not can_connect(PRO, 5) and not can_connect(PRO, 9)
    assert can_connect(MAX, 10_000)  # -1 is unlimited
    assert not can_connect(PlanLimits(0, 0), 0)  # 0 = not in the plan


def test_writes_need_a_non_zero_limit() -> None:
    assert not can_write(FREE)
    assert can_write(PRO) and can_write(MAX)


def test_downgrade_keeps_the_oldest_connections() -> None:
    conns = [conn(3, 30), conn(1, 10), conn(2, 20)]
    assert [c.id.int for c in pick_usable_connections(PlanLimits(2, 0), conns)] == [1, 2]
    assert [c.id.int for c in pick_usable_connections(FREE, conns)] == [1]
    assert pick_usable_connections(PlanLimits(0, 0), conns) == []


def test_unlimited_returns_every_live_connection_in_order() -> None:
    conns = [conn(3, 30), conn(1, 10), conn(2, 20)]
    assert [c.id.int for c in pick_usable_connections(MAX, conns)] == [1, 2, 3]


def test_revoked_connections_are_ignored() -> None:
    old = conn(1, 1).transition(ConnEvent.DISCONNECT, T0)
    conns = [old, conn(2, 5), conn(3, 6)]
    assert [c.id.int for c in pick_usable_connections(FREE, conns)] == [2]


def test_ties_on_created_at_are_broken_by_id() -> None:
    a, b, c = conn(5, 1), conn(2, 1), conn(9, 1)
    assert [x.id.int for x in pick_usable_connections(PlanLimits(2, 0), [a, b, c])] == [2, 5]
    assert pick_usable_connections(PRO, [a, b, c]) == pick_usable_connections(PRO, [c, a, b])


READ = ToolSpec("search", Risk.READ)
WRITE = ToolSpec("create", Risk.WRITE, summary_template="Create {title}")


def test_read_tools_always_run() -> None:
    for limits in (FREE, PRO, MAX):
        assert decide_call(READ, limits, 999) == (Decision.RUN, None)


def test_write_tools_on_free_are_refused() -> None:
    assert decide_call(WRITE, FREE, 0) == (Decision.REFUSE, "WRITE_NOT_IN_PLAN")


def test_write_tools_on_pro_confirm_until_the_daily_limit() -> None:
    assert decide_call(WRITE, PRO, 0) == (Decision.CONFIRM, None)
    assert decide_call(WRITE, PRO, 19) == (Decision.CONFIRM, None)
    assert decide_call(WRITE, PRO, 20) == (Decision.REFUSE, "WRITE_LIMIT_REACHED")


def test_unlimited_writes_always_confirm() -> None:
    assert decide_call(WRITE, MAX, 10_000) == (Decision.CONFIRM, None)
