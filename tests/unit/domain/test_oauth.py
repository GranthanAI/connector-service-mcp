import base64
import hashlib
import re

import pytest

from connector.oauth.domain.oauth import (
    DEFAULT_RETURN_TO,
    OAuthState,
    PkcePair,
    host_allowed,
    parse_www_authenticate,
    safe_return_to,
)

# RFC 7636 appendix B, copied from the RFC text.
RFC_VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
RFC_CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
BS = chr(92)
UNRESERVED = re.compile(r"^[A-Za-z0-9\-._~]+$")


def test_pkce_matches_the_rfc_vector() -> None:
    assert PkcePair.challenge_for(RFC_VERIFIER) == RFC_CHALLENGE


def test_pkce_new_is_well_formed() -> None:
    p = PkcePair.new()
    assert 43 <= len(p.verifier) <= 128 and UNRESERVED.match(p.verifier)
    expected = (
        base64.urlsafe_b64encode(hashlib.sha256(p.verifier.encode()).digest()).rstrip(b"=").decode()
    )
    assert p.challenge == expected
    assert len(p.challenge) == 43 and "=" not in p.challenge
    assert PkcePair.new().verifier != p.verifier


def test_pkce_and_state_reprs_hide_secrets() -> None:
    p, s = PkcePair.new(), OAuthState.new()
    for text in (repr(p), str(p), f"{p}", repr(s), str(s)):
        assert p.verifier not in text and s.raw not in text
    assert p.challenge not in repr(p)


def test_state_unpacks_and_digest_is_sha256() -> None:
    raw, digest = OAuthState.new()
    assert digest == hashlib.sha256(raw.encode()).hexdigest() == OAuthState.digest_of(raw)
    assert len(raw) >= 43 and raw != digest
    assert OAuthState.new().raw != raw


def test_parse_www_authenticate() -> None:
    h = 'Bearer realm="OAuth", resource_metadata="https://mcp.notion.com/.well-known/oauth-protected-resource", error="invalid_token"'
    p = parse_www_authenticate(h)
    assert p["resource_metadata"] == "https://mcp.notion.com/.well-known/oauth-protected-resource"
    assert p["error"] == "invalid_token" and p["realm"] == "OAuth"


def test_parse_www_authenticate_is_tolerant() -> None:
    assert parse_www_authenticate("Bearer resource_metadata=https://a.example/x") == {
        "resource_metadata": "https://a.example/x"
    }
    assert parse_www_authenticate("Bearer RESOURCE_METADATA = 'x'")["resource_metadata"] == "'x'"
    assert parse_www_authenticate("") == {}
    assert parse_www_authenticate("Bearer") == {}
    assert parse_www_authenticate('Bearer a="x\\"y"')["a"] == 'x"y'


ALLOWED = frozenset({"notion.com", "github.com"})


@pytest.mark.parametrize(
    "url",
    [
        "https://notion.com/x",
        "https://api.notion.com/v1",
        "https://mcp.notion.com:443/mcp",
        "https://A.B.NOTION.COM/",
        "https://github.com",
    ],
)
def test_host_allowed_accepts(url: str) -> None:
    assert host_allowed(url, ALLOWED)


@pytest.mark.parametrize(
    "url",
    [
        "http://notion.com/x",  # not https
        "https://notion.com.evil.io/",  # look-alike suffix
        "https://evilnotion.com/",
        "https://evil.com/?u=notion.com",
        "https://evil.com/notion.com",
        "https://127.0.0.1/",
        "https://[::1]/",
        "https://169.254.169.254/",
        "https://user:pw@notion.com/",
        "https://notion.com@evil.com/",
        "https://evil.com@notion.com/",
        "https://notion.com:8443/",
        "https://notion.com:80/",
        "https:///path",
        "https://",
        "",
        "notion.com",
        "ftp://notion.com",
        "https://nοtion.com/",  # Greek omicron
        "https://notion.com" + BS + "@evil.com/",
        "https://notion.com /",
        "https://notion.com:abc/",
    ],
)
def test_host_allowed_refuses(url: str) -> None:
    assert not host_allowed(url, ALLOWED)


def test_empty_allow_list_refuses_everything() -> None:
    assert not host_allowed("https://notion.com/", frozenset())


def test_safe_return_to() -> None:
    assert safe_return_to("/settings/connectors") == "/settings/connectors"
    assert safe_return_to("/settings/connectors/notion") == "/settings/connectors/notion"
    for bad in (None, "", "/", "/settings", "/settings/connectorsx", "//evil.com", "https://evil.com",
                "/settings/connectors/../../admin", "/settings/connectors//x", "/settings/connectors?x=1",
                BS + "settings" + BS + "connectors", "/settings/connectors/" + chr(10)):  # fmt: skip
        assert safe_return_to(bad) == DEFAULT_RETURN_TO, bad
