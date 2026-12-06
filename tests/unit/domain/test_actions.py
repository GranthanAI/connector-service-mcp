from datetime import UTC, datetime, timedelta
from itertools import product
from uuid import UUID

import pytest

from connector.domain.actions import (
    ActionEvent,
    ActionStatus,
    PendingAction,
    render_summary,
)
from connector.platform.errors import ActionExpired, ActionNotPending, InvalidTransition
from connector.platform.ids import ActionId, ConnectionId, UserId

T0 = datetime(2026, 11, 30, 12, tzinfo=UTC)


def action(status: ActionStatus = ActionStatus.PENDING) -> PendingAction:
    base = PendingAction.new(
        ActionId(UUID(int=1)),
        UserId(UUID(int=2)),
        ConnectionId(UUID(int=3)),
        "github__issue_write",
        "Create",
        T0,
    )
    if status is ActionStatus.PENDING:
        return base
    if status is ActionStatus.EXPIRED:
        return base.transition(ActionEvent.EXPIRE, T0 + timedelta(minutes=11))
    approved = base.transition(ActionEvent.APPROVE, T0)
    return {
        ActionStatus.APPROVED: approved,
        ActionStatus.DONE: approved.transition(ActionEvent.RUN_OK, T0),
        ActionStatus.FAILED: approved.transition(ActionEvent.RUN_FAILED, T0, "TIMEOUT"),
        ActionStatus.DENIED: base.transition(ActionEvent.DENY, T0),
    }[status]


def test_new_action_expires_in_ten_minutes() -> None:
    a = action()
    assert a.status is ActionStatus.PENDING and a.expires_at == T0 + timedelta(minutes=10)


def test_approve_then_run_ok_and_failed() -> None:
    approved = action().transition(ActionEvent.APPROVE, T0 + timedelta(minutes=1))
    assert approved.status is ActionStatus.APPROVED and approved.decided_at == T0 + timedelta(
        minutes=1
    )
    assert approved.transition(ActionEvent.RUN_OK, T0).status is ActionStatus.DONE
    failed = approved.transition(ActionEvent.RUN_FAILED, T0, "APP_UNAVAILABLE")
    assert failed.status is ActionStatus.FAILED and failed.error_code == "APP_UNAVAILABLE"


def test_deny() -> None:
    assert action().transition(ActionEvent.DENY, T0).status is ActionStatus.DENIED


def test_expiry_boundary() -> None:
    a = action()
    at_limit = a.expires_at
    assert (
        a.transition(ActionEvent.APPROVE, at_limit).status is ActionStatus.APPROVED
    )  # not past it yet
    with pytest.raises(ActionExpired):
        a.transition(ActionEvent.APPROVE, at_limit + timedelta(seconds=1))
    with pytest.raises(ActionExpired):
        a.transition(ActionEvent.DENY, at_limit + timedelta(seconds=1))
    with pytest.raises(InvalidTransition):
        a.transition(ActionEvent.EXPIRE, at_limit)
    assert (
        a.transition(ActionEvent.EXPIRE, at_limit + timedelta(seconds=1)).status
        is ActionStatus.EXPIRED
    )


@pytest.mark.parametrize("status", [s for s in ActionStatus if s is not ActionStatus.PENDING])
def test_deciding_a_non_pending_action_is_not_pending(status: ActionStatus) -> None:
    a = action(status)
    for event in (ActionEvent.APPROVE, ActionEvent.DENY):
        with pytest.raises(ActionNotPending):
            a.transition(event, T0)


@pytest.mark.parametrize(
    ("status", "event"), list(product(ActionStatus, (ActionEvent.RUN_OK, ActionEvent.RUN_FAILED)))
)
def test_a_run_result_is_only_valid_after_approval(
    status: ActionStatus, event: ActionEvent
) -> None:
    a = action(status)
    if status is ActionStatus.APPROVED:
        assert a.transition(event, T0).status in (ActionStatus.DONE, ActionStatus.FAILED)
    else:
        with pytest.raises(InvalidTransition):
            a.transition(event, T0)


def test_second_approve_is_not_pending() -> None:
    with pytest.raises(ActionNotPending):
        action(ActionStatus.APPROVED).transition(ActionEvent.APPROVE, T0)


# --- render_summary ---


def test_summary_substitutes_named_fields() -> None:
    out = render_summary(
        "Create issue '{title}' in {repo}", {"title": "Bug", "repo": "acme/app", "body": "SECRET"}
    )
    assert out == "Create issue 'Bug' in acme/app"


def test_summary_never_includes_fields_the_template_does_not_name() -> None:
    out = render_summary("Create {title}", {"title": "T", "body": "SECRET-BODY", "token": "TOKEN"})
    assert "SECRET-BODY" not in out and "TOKEN" not in out


def test_substituted_text_is_not_expanded_again() -> None:
    out = render_summary("Create {title}", {"title": "{body}", "body": "SECRET"})
    assert out == "Create {body}"


def test_long_values_are_cut_to_80_characters() -> None:
    out = render_summary("{a}", {"a": "x" * 500})
    assert len(out) == 80 and out.endswith("…")
    assert render_summary("{a}", {"a": "y" * 80}) == "y" * 80


def test_control_characters_are_escaped() -> None:
    out = render_summary(
        "T: {t}", {"t": "line1" + chr(10) + "line2" + chr(0) + chr(27) + "[31m" + chr(0x202E)}
    )
    assert (
        chr(10) not in out and chr(0) not in out and chr(27) not in out and chr(0x202E) not in out
    )
    assert "line1\\nline2" in out


def test_missing_fields_and_non_strings() -> None:
    assert (
        render_summary("{a} {b} {c} {d}", {"a": 5, "b": None, "c": ["x", 1]})
        == '5 (none) ["x", 1] (not set)'
    )
    assert render_summary("no fields", {"a": "x"}) == "no fields"


def test_dotted_paths_follow_dicts_and_list_indexes() -> None:
    args = {
        "pages": [{"properties": {"title": "Q1 plan"}}, {"properties": {"title": "Q2"}}],
        "meta": {"repo": {"name": "r"}},
    }
    assert (
        render_summary("Create {pages.0.properties.title} / {pages.1.properties.title}", args)
        == "Create Q1 plan / Q2"
    )
    assert render_summary("in {meta.repo.name}", args) == "in r"


def test_a_missing_dotted_path_renders_not_set_and_never_raises() -> None:
    args = {"pages": [{"properties": {}}], "title": "t"}
    for template in (
        "{pages.0.properties.title}",
        "{pages.5.properties.title}",
        "{pages.x}",
        "{title.deeper}",
        "{nope.a.b}",
    ):
        assert render_summary(template, args) == "(not set)", template


def test_dotted_values_are_escaped_and_cut_like_top_level_ones() -> None:
    args = {"pages": [{"properties": {"title": "a\nb" + "x" * 200}}]}
    out = render_summary("T: {pages.0.properties.title}", args)
    assert "\n" not in out and "a\\nb" in out and len(out) <= len("T: ") + 80


def test_only_named_paths_are_ever_rendered() -> None:
    args = {"pages": [{"properties": {"title": "T"}, "secret": "SECRET-BODY"}]}
    assert "SECRET" not in render_summary("{pages.0.properties.title}", args)
