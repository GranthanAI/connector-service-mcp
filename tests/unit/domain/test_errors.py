import re
from pathlib import Path

from connector.platform import errors
from connector.platform.errors import ConnectorError, all_error_classes

HLD = Path(__file__).resolve().parents[3] / "docs" / "hld.md"


def test_codes_are_unique_and_complete() -> None:
    classes = all_error_classes()
    codes = [c.code for c in classes]
    assert len(codes) == len(set(codes))
    assert len(classes) >= 19
    for c in classes:
        assert re.fullmatch(r"[A-Z][A-Z_]+", c.code)
        assert 400 <= c.http_status <= 599


def test_statuses_and_retryable_flags_follow_the_lld() -> None:
    expected = {
        "APP_NOT_SUPPORTED": (404, False), "CONNECTOR_LIMIT": (403, False),
        "ALREADY_CONNECTED": (409, False), "OAUTH_STATE_INVALID": (400, False),
        "OAUTH_DENIED": (400, False), "OAUTH_EXCHANGE_FAILED": (502, False),
        "NOT_CONNECTED": (404, False), "NEEDS_REAUTH": (409, False),
        "TOOL_NOT_ALLOWED": (403, False), "INVALID_ARGS": (422, False),
        "TOOL_ERROR": (422, False), "WRITE_NOT_IN_PLAN": (403, False),
        "RATE_LIMITED": (429, True), "APP_RATE_LIMITED": (429, True),
        "APP_UNAVAILABLE": (502, True), "TIMEOUT": (504, True),
        "ACTION_EXPIRED": (410, False), "ACTION_NOT_PENDING": (409, False),
        "APP_MISCONFIGURED": (500, False),
    }  # fmt: skip
    actual = {c.code: (c.http_status, c.retryable) for c in all_error_classes()}
    for code, value in expected.items():
        assert actual[code] == value, code


def test_every_code_in_the_hld_table_exists() -> None:
    text = HLD.read_text(encoding="utf-8")
    start = text.index("**Error codes**")
    table = text[start:].split("\n\n")[1]
    hld_codes: set[str] = set()
    for line in table.splitlines()[2:]:
        first_cell = line.split("|")[1]
        hld_codes.update(re.findall(r"`([A-Z][A-Z_]+)`", first_cell))
    assert len(hld_codes) >= 17, hld_codes
    known = {c.code for c in all_error_classes()}
    assert hld_codes <= known, hld_codes - known


def test_error_carries_detail_and_extra_and_repr_hides_extra() -> None:
    err = errors.RateLimited("slow down", retry_after=7, secret="abc")
    assert err.detail == "slow down"
    assert err.extra["retry_after"] == 7
    assert "abc" not in repr(err)
    assert isinstance(err, ConnectorError)


def test_catalog_error_lists_every_problem() -> None:
    err = errors.CatalogError(["a is bad", "b is bad"])
    assert err.problems == ["a is bad", "b is bad"]
    assert "a is bad" in str(err) and "b is bad" in str(err)
