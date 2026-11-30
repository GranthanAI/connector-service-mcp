from datetime import UTC, datetime, timedelta
from uuid import UUID

from hypothesis import given, settings
from hypothesis import strategies as st

from connector.domain.catalog import AdapterKind, AppSpec, AuthKind, Catalog, Risk, ToolSpec
from connector.domain.connection import Connection, ConnEvent, ConnStatus
from connector.domain.errors import InvalidTransition
from connector.domain.ids import ConnectionId, UserId
from connector.domain.oauth import host_allowed
from connector.domain.results import truncate_text
from connector.domain.tool_names import NAME_RE, expose_name

FAST = settings(max_examples=150, deadline=None)
T0 = datetime(2026, 11, 30, tzinfo=UTC)


@FAST
@given(st.lists(st.sampled_from(list(ConnEvent)), max_size=30))
def test_random_event_sequences_keep_the_connection_invariants(events: list[ConnEvent]) -> None:
    conn = Connection.connect(ConnectionId(UUID(int=1)), UserId(UUID(int=2)), "github", T0)
    revoked = False
    for i, event in enumerate(events):
        before = conn
        try:
            conn = conn.transition(event, T0 + timedelta(minutes=i))
        except InvalidTransition:
            assert conn == before  # a refused event changes nothing
        if revoked:
            assert conn.status is ConnStatus.REVOKED  # terminal
        revoked = revoked or conn.status is ConnStatus.REVOKED
        assert (conn.needs_reauth_since is not None) == (conn.status is ConnStatus.NEEDS_REAUTH)
        assert (conn.revoked_at is not None) == (conn.status is ConnStatus.REVOKED)
        assert conn.is_live == (conn.status is not ConnStatus.REVOKED)


text_with_surrogates = st.text(
    alphabet=st.characters(min_codepoint=0, max_codepoint=0x10FFFF, blacklist_categories=()),
    max_size=300,
) | st.lists(
    st.sampled_from(["a", "\n", "é", "\U0001f600", chr(0xD83D), chr(0xDE00), " "]), max_size=300
).map("".join)


@FAST
@given(text_with_surrogates, st.integers(min_value=0, max_value=350))
def test_truncation_never_exceeds_the_limit_or_splits_a_pair(text: str, limit: int) -> None:
    out, truncated, total = truncate_text(text, limit)
    assert total == len(text)
    assert len(out) <= limit or not truncated and out == text
    assert text.startswith(out)
    assert truncated == (len(text) > limit)
    if not truncated:
        assert out == text
    elif out and out != text:
        # not cut between a high and a low surrogate (unless the text itself began that way at the cut)
        nxt = text[len(out)]
        assert not (("\ud800" <= out[-1] <= "\udbff") and ("\udc00" <= nxt <= "\udfff"))


@FAST
@given(st.text(max_size=300), st.integers(min_value=1, max_value=300))
def test_truncated_text_round_trips_through_utf8(text: str, limit: int) -> None:
    out, _, _ = truncate_text(text, limit)
    out.encode("utf-8")  # never raises: no half characters in ordinary text


app_ids = st.from_regex(r"[a-z][a-z0-9]{1,19}", fullmatch=True)
remote_names = st.text(
    alphabet=st.characters(min_codepoint=33, max_codepoint=126), min_size=1, max_size=30
)


def spec(app_id: str, names: list[str]) -> AppSpec:
    return AppSpec(
        app_id=app_id, name=app_id, enabled=True, adapter=AdapterKind.REMOTE_MCP,
        auth=AuthKind.OAUTH_STATIC, mcp_url=None, allowed_hosts=frozenset(), scopes=(),
        authorize_url=None, token_url=None, revoke_kind=None,
        tools={n: ToolSpec(n, Risk.READ) for n in names},
    )  # fmt: skip


@FAST
@given(app_ids, st.lists(remote_names, min_size=1, max_size=8, unique=True))
def test_split_of_expose_gives_back_the_original(app_id: str, names: list[str]) -> None:
    exposed = {}
    for n in names:
        e = expose_name(app_id, n)
        exposed.setdefault(e, []).append(n)
    unique = [
        ns[0] for ns in exposed.values() if len(ns) == 1
    ]  # skip names that collide after replacement
    if not unique:
        return
    cat = Catalog.build("v", [spec(app_id, unique)])
    for n in unique:
        e = cat.exposed_name(app_id, n)
        assert NAME_RE.match(e)
        assert cat.split(e) == (app_id, n)


@FAST
@given(st.text(max_size=60))
def test_host_allowed_never_accepts_a_url_whose_host_is_not_covered(path: str) -> None:
    allowed = frozenset({"notion.com"})
    assert not host_allowed("https://notion.com.evil.io/" + path, allowed)
    assert not host_allowed("https://evil.io/" + path + "?x=notion.com", allowed)
