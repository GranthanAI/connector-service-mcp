from datetime import UTC, datetime, timedelta

from connector.oauth.domain.tokens import TokenSet, merge_refresh, needs_refresh

NOW = datetime(2026, 11, 30, 12, tzinfo=UTC)


def ts(
    expires_in: timedelta | None, refresh: str | None = "RT-old", scope: str | None = "repo"
) -> TokenSet:
    return TokenSet("AT-secret", refresh, None if expires_in is None else NOW + expires_in, scope)


def test_no_expiry_never_refreshes() -> None:
    assert not needs_refresh(ts(None), NOW + timedelta(days=3650))


def test_refresh_skew_boundaries() -> None:
    assert not needs_refresh(ts(timedelta(minutes=2, seconds=1)), NOW)
    assert needs_refresh(ts(timedelta(minutes=2)), NOW)  # exactly the skew: refresh
    assert needs_refresh(ts(timedelta(seconds=1)), NOW)
    assert needs_refresh(ts(timedelta(seconds=-5)), NOW)  # already expired


def test_custom_skew() -> None:
    assert needs_refresh(ts(timedelta(minutes=9)), NOW, skew=timedelta(minutes=10))
    assert not needs_refresh(ts(timedelta(minutes=9)), NOW, skew=timedelta(minutes=1))


def test_merge_keeps_the_old_refresh_token_when_none_is_sent() -> None:
    merged = merge_refresh(ts(None), TokenSet("AT-new", None, NOW + timedelta(hours=1), None))
    assert merged.access_token == "AT-new"
    assert merged.refresh_token == "RT-old"
    assert merged.scope == "repo"
    assert merged.expires_at == NOW + timedelta(hours=1)


def test_merge_takes_a_rotated_refresh_token() -> None:
    merged = merge_refresh(ts(None), TokenSet("AT-new", "RT-new", None, "repo user"))
    assert merged.refresh_token == "RT-new"
    assert merged.scope == "repo user"


def test_repr_and_str_never_show_tokens() -> None:
    t = ts(timedelta(hours=1))
    for text in (repr(t), str(t), f"{t}", f"{t!r}", repr([t]), repr({"t": t})):
        assert "AT-secret" not in text and "RT-old" not in text
    assert repr(t) == "TokenSet(***)"
