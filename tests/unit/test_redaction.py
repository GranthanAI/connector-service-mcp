import json

import structlog

from connector.platform.redaction import REDACTED, redact, sentry_before_send, structlog_processor


def test_bearer_strings_are_masked_anywhere() -> None:
    out = redact("call failed with Authorization: Bearer abc.DEF-123_xyz== and more")
    assert "abc.DEF-123_xyz" not in out
    assert REDACTED in out
    assert "abcdef" not in redact("bearer abcdef")


def test_token_like_keys_are_masked() -> None:
    event = {
        "access_token": "AT",
        "refresh_token": "RT",
        "client_secret": "CS",
        "code": "OAUTHCODE",
        "Authorization": "Bearer X",
        "cookie": "c",
        "password": "p",
        "args": {"q": "my private query"},
        "content": "page text",
        "event": "ok",
    }
    out = redact(event)
    assert all(out[k] == REDACTED for k in event if k != "event")
    assert out["event"] == "ok"


def test_nested_values_are_masked() -> None:
    out = redact({"outer": [{"id_token": "T", "note": "Bearer zzz"}]})
    assert out["outer"][0]["id_token"] == REDACTED
    assert "zzz" not in out["outer"][0]["note"]


def test_safe_keys_stay_visible() -> None:
    event = {
        "error_code": "NEEDS_REAUTH",
        "status_code": 401,
        "app_id": "notion",
        "duration_ms": 12,
    }
    assert redact(event) == event


def test_input_is_not_mutated() -> None:
    original = {"token": "T", "nested": {"secret": "S"}}
    redact(original)
    assert original == {"token": "T", "nested": {"secret": "S"}}


def test_structlog_processor_end_to_end() -> None:
    lines: list[str] = []

    class Sink:
        def msg(self, m: str) -> None:
            lines.append(m)

        info = msg

    structlog.configure(
        processors=[structlog_processor, structlog.processors.JSONRenderer()],
        logger_factory=lambda *_: Sink(),
    )
    try:
        structlog.get_logger().info(
            "connected", app_id="github", access_token="AT-SECRET", note="Bearer LEAK123"
        )
    finally:
        structlog.reset_defaults()
    text = lines[0]
    assert "AT-SECRET" not in text and "LEAK123" not in text
    assert json.loads(text)["app_id"] == "github"


def test_sentry_hook_masks() -> None:
    out = sentry_before_send({"extra": {"refresh_token": "RT"}, "message": "Bearer abc"}, None)
    assert out is not None
    assert out["extra"]["refresh_token"] == REDACTED
    assert "abc" not in out["message"]
