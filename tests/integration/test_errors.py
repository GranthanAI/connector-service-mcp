"""Every error renders as problem+json; nothing sensitive leaks."""

import httpx
import pytest
from fastapi import APIRouter
from pydantic import BaseModel

from connector.api.app_factory import create_app
from connector.platform.errors import (
    HIDDEN_FROM_CALLERS,
    ConnectorError,
    DecryptError,
    RateLimited,
    all_error_classes,
)
from tests.support.containers import GATEWAY_SECRET, fake_container

HEADERS = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": "0192f0c4-0000-7000-8000-000000000001"}
SECRET = "SUPER-SECRET-VALUE-123"
CLASSES = {c.__name__: c for c in all_error_classes()}


class Body(BaseModel):
    name: str
    count: int


@pytest.fixture
async def client():  # type: ignore[no-untyped-def]
    app = create_app(fake_container())
    router = APIRouter(prefix="/connectors/v1")

    @router.get("/raise/{name}")
    async def raise_it(name: str) -> None:
        raise CLASSES[name](f"detail for {name}", retry_after=7, token=SECRET)

    @router.get("/boom")
    async def boom() -> None:
        raise RuntimeError(f"database password is {SECRET}")

    @router.post("/validate")
    async def validate(body: Body) -> dict[str, str]:
        return {"name": body.name}

    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


@pytest.mark.parametrize("name", sorted(CLASSES))
async def test_every_error_class_renders_its_code_and_status(client, name: str) -> None:  # type: ignore[no-untyped-def]
    cls = CLASSES[name]
    r = await client.get(f"/connectors/v1/raise/{name}", headers=HEADERS)
    body = r.json()
    assert r.headers["content-type"] == "application/problem+json"
    if issubclass(cls, HIDDEN_FROM_CALLERS):
        assert (r.status_code, body["code"]) == (500, "INTERNAL")
        assert body["detail"] == "Something went wrong."
        assert "detail for" not in r.text
    else:
        assert (r.status_code, body["code"]) == (cls.http_status, cls.code)
        assert body["detail"] == f"detail for {name}"
        assert body["status"] == cls.http_status
        assert body["type"].startswith("https://granthan.ai/errors/")
        assert body["title"]
    assert body["correlation_id"] and body["correlation_id"] == r.headers["x-correlation-id"]
    assert SECRET not in r.text  # extras (tokens) are never rendered


@pytest.mark.parametrize("name", sorted(n for n, c in CLASSES.items() if c.retryable))
async def test_retryable_errors_carry_retry_after(client, name: str) -> None:  # type: ignore[no-untyped-def]
    r = await client.get(f"/connectors/v1/raise/{name}", headers=HEADERS)
    assert r.headers["retry-after"] == "7" and r.json()["retry_after"] == 7


@pytest.mark.parametrize("name", sorted(n for n, c in CLASSES.items() if not c.retryable))
async def test_non_retryable_errors_have_no_retry_after(client, name: str) -> None:  # type: ignore[no-untyped-def]
    r = await client.get(f"/connectors/v1/raise/{name}", headers=HEADERS)
    assert "retry-after" not in r.headers and "retry_after" not in r.json()


async def test_retry_after_is_optional_and_rounds_up() -> None:
    from connector.api.errors import render

    assert "retry-after" not in render(RateLimited("slow")).headers
    assert render(RateLimited("slow", retry_after=0.2)).headers["retry-after"] == "1"
    assert render(RateLimited("slow", retry_after=2.1)).headers["retry-after"] == "3"
    assert "retry-after" not in render(RateLimited("slow", retry_after="soon")).headers


async def test_validation_errors_list_fields_never_values(client) -> None:  # type: ignore[no-untyped-def]
    r = await client.post(
        "/connectors/v1/validate",
        headers=HEADERS,
        json={"name": 5, "count": SECRET, "extra": SECRET},
    )
    body = r.json()
    assert r.status_code == 422 and body["code"] == "INVALID_REQUEST"
    assert SECRET not in r.text
    assert any(e.startswith("body.count") for e in body["errors"])
    r = await client.post(
        "/connectors/v1/validate", headers=HEADERS, content=b"{not json " + SECRET.encode()
    )
    assert r.status_code == 422 and SECRET not in r.text


async def test_decrypt_error_and_raw_exceptions_are_500_internal_with_only_the_correlation_id(
    client,
) -> None:  # type: ignore[no-untyped-def]
    r = await client.get("/connectors/v1/raise/DecryptError", headers=HEADERS)
    assert r.status_code == 500 and r.json()["code"] == "INTERNAL"
    r = await client.get(
        "/connectors/v1/boom", headers={**HEADERS, "X-Correlation-ID": "trace-abc"}
    )
    body = r.json()
    assert r.status_code == 500 and body["code"] == "INTERNAL"
    assert body["correlation_id"] == "trace-abc" and r.headers["x-correlation-id"] == "trace-abc"
    assert SECRET not in r.text and "RuntimeError" not in r.text and "password" not in r.text


async def test_decrypt_error_counts_nothing_itself_but_is_a_connector_error() -> None:
    assert issubclass(DecryptError, ConnectorError) and DecryptError.code == "DECRYPT_FAILED"


async def test_unknown_routes_are_plain_404(client) -> None:  # type: ignore[no-untyped-def]
    r = await client.get("/connectors/v1/nope", headers=HEADERS)
    assert r.status_code == 404
