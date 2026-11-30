import httpx
import pytest
from fastapi import APIRouter, Request

from connector.api.app_factory import create_app
from connector.api.middleware.body_limit import MAX_BYTES
from tests.support.containers import GATEWAY_SECRET, fake_container

HEADERS = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": "0192f0c4-0000-7000-8000-000000000001"}


@pytest.fixture
async def client():  # type: ignore[no-untyped-def]
    app = create_app(fake_container())
    router = APIRouter(prefix="/connectors/v1")

    @router.post("/size")
    async def size(request: Request) -> dict[str, int]:
        return {"bytes": len(await request.body())}

    app.include_router(router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def test_a_body_at_the_limit_passes_and_one_byte_more_is_413(client) -> None:  # type: ignore[no-untyped-def]
    ok = await client.post("/connectors/v1/size", headers=HEADERS, content=b"x" * MAX_BYTES)
    assert ok.status_code == 200 and ok.json() == {"bytes": MAX_BYTES}
    big = await client.post("/connectors/v1/size", headers=HEADERS, content=b"x" * (MAX_BYTES + 1))
    assert big.status_code == 413 and big.json()["code"] == "REQUEST_TOO_LARGE"
    assert big.headers["content-type"] == "application/problem+json"


async def test_a_streamed_body_without_content_length_is_cut_at_the_limit(client) -> None:  # type: ignore[no-untyped-def]
    async def chunks(total: int):  # type: ignore[no-untyped-def]
        sent = 0
        while sent < total:
            yield b"y" * 4096
            sent += 4096

    ok = await client.post("/connectors/v1/size", headers=HEADERS, content=chunks(MAX_BYTES))
    assert ok.status_code == 200 and ok.json() == {"bytes": MAX_BYTES}
    big = await client.post("/connectors/v1/size", headers=HEADERS, content=chunks(MAX_BYTES * 4))
    assert big.status_code == 413


async def test_a_lying_content_length_is_still_bounded(client) -> None:  # type: ignore[no-untyped-def]
    r = await client.post(
        "/connectors/v1/size", headers={**HEADERS, "Content-Length": "999999"}, content=b"small"
    )
    assert r.status_code == 413
    r = await client.post(
        "/connectors/v1/size", headers={**HEADERS, "Content-Length": "abc"}, content=b""
    )
    assert r.status_code in (400, 413)


async def test_the_limit_applies_before_authentication_work_and_to_every_route(client) -> None:  # type: ignore[no-untyped-def]
    r = await client.post(
        "/connectors/v1/size", content=b"x" * (MAX_BYTES + 1)
    )  # no credentials at all
    assert r.status_code == 413  # cheap to refuse: the body is never handed to anything
    r = await client.post("/internal/ping", content=b"x" * (MAX_BYTES + 1))
    assert r.status_code == 413
