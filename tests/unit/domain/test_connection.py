from datetime import UTC, datetime, timedelta
from itertools import product
from uuid import UUID

import pytest

from connector.connections.domain import Connection, ConnEvent, ConnStatus
from connector.platform.errors import InvalidTransition
from connector.platform.ids import ConnectionId, UserId

T0 = datetime(2026, 11, 30, 12, tzinfo=UTC)
T1 = T0 + timedelta(minutes=5)

ALLOWED = {
    (ConnStatus.ACTIVE, ConnEvent.REFRESH_FAILED): ConnStatus.NEEDS_REAUTH,
    (ConnStatus.ACTIVE, ConnEvent.SECOND_401): ConnStatus.NEEDS_REAUTH,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.REAUTH_OK): ConnStatus.ACTIVE,
    (ConnStatus.ACTIVE, ConnEvent.DISCONNECT): ConnStatus.REVOKED,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.DISCONNECT): ConnStatus.REVOKED,
    (ConnStatus.ACTIVE, ConnEvent.PURGE): ConnStatus.REVOKED,
    (ConnStatus.NEEDS_REAUTH, ConnEvent.PURGE): ConnStatus.REVOKED,
}


def conn(status: ConnStatus) -> Connection:
    c = Connection.connect(ConnectionId(UUID(int=1)), UserId(UUID(int=2)), "github", T0)
    if status is ConnStatus.NEEDS_REAUTH:
        return c.transition(ConnEvent.SECOND_401, T0)
    if status is ConnStatus.REVOKED:
        return c.transition(ConnEvent.DISCONNECT, T0)
    return c


def test_connect_creates_an_active_row() -> None:
    c = conn(ConnStatus.ACTIVE)
    assert c.status is ConnStatus.ACTIVE and c.is_live
    assert c.needs_reauth_since is None and c.revoked_at is None


@pytest.mark.parametrize(("status", "event"), list(product(ConnStatus, ConnEvent)))
def test_every_pair_is_allowed_or_refused_exactly_as_drawn(
    status: ConnStatus, event: ConnEvent
) -> None:
    c = conn(status)
    if (status, event) in ALLOWED:
        assert c.transition(event, T1).status is ALLOWED[(status, event)]
    else:
        with pytest.raises(InvalidTransition):
            c.transition(event, T1)


def test_needs_reauth_since_is_set_only_in_needs_reauth() -> None:
    bad = conn(ConnStatus.ACTIVE).transition(ConnEvent.REFRESH_FAILED, T1)
    assert bad.needs_reauth_since == T1
    back = bad.transition(ConnEvent.REAUTH_OK, T1 + timedelta(hours=1))
    assert back.status is ConnStatus.ACTIVE and back.needs_reauth_since is None
    gone = bad.transition(ConnEvent.DISCONNECT, T1)
    assert gone.needs_reauth_since is None and gone.revoked_at == T1


def test_revoked_is_terminal_and_not_live() -> None:
    c = conn(ConnStatus.REVOKED)
    assert not c.is_live
    for event in ConnEvent:
        with pytest.raises(InvalidTransition):
            c.transition(event, T1)


def test_transition_returns_a_new_object() -> None:
    a = conn(ConnStatus.ACTIVE)
    b = a.transition(ConnEvent.SECOND_401, T1)
    assert a.status is ConnStatus.ACTIVE and b is not a
