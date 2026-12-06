"""OAuth helpers (LLD 4.4): PKCE, state, WWW-Authenticate parsing, host checks, return paths."""

import base64
import hashlib
import ipaddress
import re
import secrets
from collections.abc import Iterator
from dataclasses import dataclass, field
from urllib.parse import urlsplit

DEFAULT_RETURN_TO = "/settings/connectors"


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


@dataclass(frozen=True)
class PkcePair:
    verifier: str = field(repr=False)
    challenge: str

    @classmethod
    def new(cls) -> "PkcePair":
        verifier = secrets.token_urlsafe(64)  # 86 characters of the RFC 7636 unreserved set
        return cls(verifier=verifier, challenge=cls.challenge_for(verifier))

    @staticmethod
    def challenge_for(verifier: str) -> str:
        """S256: base64url(sha256(verifier)) without padding."""
        return _b64url(hashlib.sha256(verifier.encode("ascii")).digest())

    def __repr__(self) -> str:
        return "PkcePair(***)"

    __str__ = __repr__


@dataclass(frozen=True)
class OAuthState:
    raw: str = field(repr=False)
    digest: str

    @classmethod
    def new(cls) -> "OAuthState":
        raw = _b64url(secrets.token_bytes(32))
        return cls(raw=raw, digest=cls.digest_of(raw))

    @staticmethod
    def digest_of(raw: str) -> str:
        """Only this SHA-256 hex digest is used as the storage key."""
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def __iter__(self) -> Iterator[str]:  # raw, digest = OAuthState.new()
        yield self.raw
        yield self.digest

    def __repr__(self) -> str:
        return "OAuthState(***)"

    __str__ = __repr__


_PARAM = re.compile(r'([A-Za-z_][A-Za-z0-9_\-]*)\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^\s,]+))')


def parse_www_authenticate(header: str) -> dict[str, str]:
    """Parameters of a WWW-Authenticate challenge (`resource_metadata`, `error`, `scope` ...), keys lower-cased.
    Tolerant of quoted and bare values and of the scheme word in front."""
    params: dict[str, str] = {}
    for m in _PARAM.finditer(header or ""):
        value = m.group(2) if m.group(2) is not None else m.group(3)
        params.setdefault(m.group(1).lower(), re.sub(r"\\(.)", r"\1", value))
    return params


def host_allowed(url: str, allowed: frozenset[str]) -> bool:
    """https only; host equal to an allowed host or a subdomain of one; no IP literals, no userinfo,
    no port other than 443, no empty or non-ASCII host."""
    if not isinstance(url, str) or not allowed:
        return False
    if any(ch in url for ch in ("\\", " ", "\t", "\r", "\n", "\x00")):
        return False
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return False
    if parts.scheme != "https" or port not in (None, 443):
        return False
    if "@" in parts.netloc or parts.username is not None or parts.password is not None:
        return False
    host = parts.hostname
    if not host or not host.isascii():
        return False
    host = host.rstrip(".").lower()
    if not host:
        return False
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    return any(host == a.lower() or host.endswith("." + a.lower()) for a in allowed)


_RETURN_RE = re.compile(r"^/settings/connectors(?:/[A-Za-z0-9_\-.~]+)*$")


def safe_return_to(path: str | None) -> str:
    """Only `/settings/connectors` and paths under it; anything else becomes the default."""
    if not path or not _RETURN_RE.match(path) or ".." in path.split("/"):
        return DEFAULT_RETURN_TO
    return path
