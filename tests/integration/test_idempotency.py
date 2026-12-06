import asyncio
from uuid import uuid4

import httpx
import pytest
from fastapi import APIRouter
from pydantic import BaseModel

from connector.api.app_factory import create_app
from connector.api.idempotency import IdempotentRoute
from connector.platform.errors import ConnectorLimit
from tests.fakes.ports import FakeState
from tests.support.clock import FrozenClock
from tests.support.containers import GATEWAY_SECRET, fake_container

USER = "0192f0c4-0000-7000-8000-000000000001"
HEADERS = {"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": USER}


class Payload(BaseModel):
    name: str


class Env:
    def __init__(self) -> None:
        self.clock = FrozenClock()
        self.state = FakeState()
        self.runs = 0
        self.gate = asyncio.Event()
        self.gate.set()
        self.fail_with: Exception | None = None
        app = create_app(fake_container(self.state, clock=self.clock))
        router = APIRouter(prefix="/connectors/v1", route_class=IdempotentRoute)

        @router.post("/things", status_code=201)
        async def create(body: Payload) -> dict[str, object]:
            self.runs += 1
            await self.gate.wait()
            if self.fail_with is not None:
                raise self.fail_with
            return {"id": str(uuid4()), "name": body.name, "run": self.runs}

        @router.post("/things/{thing_id}/approve")
        async def approve(thing_id: str) -> dict[str, str]:
            self.runs += 1
            return {"id": thing_id}

        app.include_router(router)
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        )

    async def post(
        self,
        key: str | None,
        name: str = "a",
        user: str = USER,
        path: str = "/connectors/v1/things",
    ) -> httpx.Response:
        headers = {**HEADERS, "X-User-Id": user}
        if key is not None:
            headers["Idempotency-Key"] = key
        return await self.client.post(path, headers=headers, json={"name": name})


@pytest.fixture
async def env():  # type: ignore[no-untyped-def]
    e = Env()
    yield e
    await e.client.aclose()


async def test_the_same_key_and_body_replays_the_first_response(env: Env) -> None:
    first = await env.post("key-1")
    second = await env.post("key-1")
    assert first.status_code == second.status_code == 201
    assert first.json() == second.json()  # same id: the handler did not run again
    assert env.runs == 1
    assert (
        "idempotent-replay" not in first.headers and second.headers["idempotent-replay"] == "true"
    )


async def test_the_same_key_with_a_different_body_is_422(env: Env) -> None:
    await env.post("key-1", name="a")
    r = await env.post("key-1", name="b")
    assert r.status_code == 422 and r.json()["code"] == "IDEMPOTENCY_MISMATCH"
    assert env.runs == 1


async def test_a_request_still_running_is_409(env: Env) -> None:
    env.gate.clear()
    slow = asyncio.create_task(env.post("key-1"))
    await asyncio.sleep(0.1)
    r = await env.post("key-1")
    assert r.status_code == 409 and r.json()["code"] == "IDEMPOTENCY_IN_PROGRESS"
    assert r.headers["retry-after"] == "1"
    env.gate.set()
    first = await slow
    assert first.status_code == 201 and env.runs == 1
    assert (await env.post("key-1")).json() == first.json()  # and now it replays


async def test_a_missing_or_bad_key_is_400_and_the_handler_does_not_run(env: Env) -> None:
    for key in (None, "", "has space", "x" * 256, "tab\there"):
        r = await env.post(key)
        assert r.status_code == 400 and r.json()["code"] == "IDEMPOTENCY_KEY_REQUIRED", key
    assert env.runs == 0 and env.state.idempotency == {}


async def test_keys_are_per_user_and_per_route(env: Env) -> None:
    a = await env.post("same", user=USER)
    b = await env.post("same", user=str(uuid4()))
    assert a.json()["id"] != b.json()["id"] and env.runs == 2
    c = await env.post("same", path="/connectors/v1/things/abc/approve")
    assert c.status_code == 200 and env.runs == 3  # another route template, same key and user


async def test_the_stored_response_expires_after_24_hours(env: Env) -> None:
    first = await env.post("key-1")
    env.clock.advance(hours=23, minutes=59)
    assert (await env.post("key-1")).json() == first.json() and env.runs == 1
    env.clock.advance(minutes=2)
    again = await env.post("key-1")
    assert again.json()["id"] != first.json()["id"] and env.runs == 2  # a new request, not a replay


async def test_a_4xx_answer_is_stored_and_replayed(env: Env) -> None:
    env.fail_with = ConnectorLimit("plan limit reached")
    first = await env.post("key-1")
    env.fail_with = None
    second = await env.post("key-1")
    assert first.status_code == second.status_code == 403
    assert second.json()["code"] == "CONNECTOR_LIMIT" and env.runs == 1


async def test_a_5xx_is_not_stored_so_the_client_can_retry(env: Env) -> None:
    env.fail_with = RuntimeError("boom")
    first = await env.post("key-1")
    assert first.status_code == 500
    env.fail_with = None
    second = await env.post("key-1")
    assert second.status_code == 201 and env.runs == 2


async def test_an_invalid_body_is_422_and_does_not_burn_the_key(env: Env) -> None:
    r = await env.client.post(
        "/connectors/v1/things", headers={**HEADERS, "Idempotency-Key": "key-1"}, json={"wrong": 1}
    )
    assert r.status_code == 422 and r.json()["code"] == "INVALID_REQUEST"
    ok = await env.post("key-1")
    assert ok.status_code == 201
