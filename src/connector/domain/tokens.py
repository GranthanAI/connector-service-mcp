"""Token sets (LLD 4.3). The repr never shows a token."""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta

DEFAULT_SKEW = timedelta(minutes=2)


@dataclass(frozen=True)
class TokenSet:
    access_token: str
    refresh_token: str | None
    expires_at: datetime | None  # None = does not expire (GitHub OAuth app)
    scope: str | None
    # Account fields the app returned with the token (Notion: workspace_id, workspace_name). Never stored with the tokens.
    identity: Mapping[str, str] = field(default_factory=dict, compare=False)

    def __repr__(self) -> str:
        return "TokenSet(***)"

    __str__ = __repr__


def needs_refresh(t: TokenSet, now: datetime, skew: timedelta = DEFAULT_SKEW) -> bool:
    """True when the access token expires within `skew`. A token with no expiry never needs one."""
    if t.expires_at is None:
        return False
    return now + skew >= t.expires_at


def merge_refresh(old: TokenSet, response: TokenSet) -> TokenSet:
    """The refreshed set. Keeps the old refresh token (and scope) when the server sent none."""
    merged = replace(response)
    if response.refresh_token is None:
        merged = replace(merged, refresh_token=old.refresh_token)
    if response.scope is None:
        merged = replace(merged, scope=old.scope)
    return merged
