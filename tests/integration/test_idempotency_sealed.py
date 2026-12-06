"""OAuth start routes: the stored response holds the one-time state, so it is sealed, short-lived and never plain."""

import contextlib
import json
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform.db import tables
from tests.support import infra
from tests.support.notion_env import notion_env


def state_of(url: str) -> str:
    return parse_qs(urlsplit(url).query)["state"][0]


async def post(env, user, key: str, path: str = "/connectors/v1/apps/github/connect"):  # type: ignore[no-untyped-def]
    return await env.client.post(path, headers=env.headers(user, key), json={})


async def stored(env, user):  # type: ignore[no-untyped-def]
    async with env.engine.connect() as c:
        rows = (
            await c.execute(
                sa.select(tables.idempotency_keys).where(
                    tables.idempotency_keys.c.scope.like(f"{user}:%")
                )
            )
        ).all()
    return rows


async def test_the_raw_state_never_appears_in_the_idempotency_table(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        r = await post(env, user, "key-1")
        assert r.status_code == 200
        raw_state, url = state_of(r.json()["authorize_url"]), r.json()["authorize_url"]
        (row,) = await stored(env, user)
        text = json.dumps(row.response)
        assert set(row.response) == {"sealed", "key_id"}
        assert (
            raw_state not in text
            and url not in text
            and "authorize" not in text
            and "state" not in text
        )
        assert row.status_code == 200


async def test_a_replay_within_ten_minutes_returns_the_same_url(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        first = await post(env, user, "key-1")
        env.clock.advance(minutes=9, seconds=59)
        again = await post(env, user, "key-1")
        assert again.status_code == 200 and again.headers["idempotent-replay"] == "true"
        assert again.json() == first.json()
        assert env.server.counters.get("probe", 0) == 0  # GitHub: nothing was called either way


async def test_after_ten_minutes_the_same_key_makes_a_new_url(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        first = await post(env, user, "key-1")
        env.clock.advance(minutes=10, seconds=1)  # the first state has expired by now
        second = await post(env, user, "key-1")
        assert second.status_code == 200 and "idempotent-replay" not in second.headers
        assert state_of(second.json()["authorize_url"]) != state_of(first.json()["authorize_url"])
        assert (
            await post(env, user, "key-1")
        ).json() == second.json()  # and that one is replayable again


async def test_a_tampered_stored_response_is_a_500_and_the_key_is_released(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        first = await post(env, user, "key-1")
        (row,) = await stored(env, user)
        sealed = row.response["sealed"]
        flipped = ("A" if sealed[0] != "A" else "B") + sealed[1:]
        async with env.engine.begin() as c:
            await c.execute(
                sa.update(tables.idempotency_keys)
                .where(
                    tables.idempotency_keys.c.scope == row.scope,
                    tables.idempotency_keys.c.key == row.key,
                )
                .values(response={**row.response, "sealed": flipped})
            )
        broken = await post(env, user, "key-1")
        assert broken.status_code == 500 and broken.json()["code"] == "INTERNAL"
        assert "sealed" not in broken.text and first.json()["authorize_url"] not in broken.text
        assert await stored(env, user) == []  # released: nothing left that could fail again
        retry = await post(env, user, "key-1")
        assert retry.status_code == 200 and state_of(retry.json()["authorize_url"]) != state_of(
            first.json()["authorize_url"]
        )


async def test_garbage_in_the_row_and_another_users_row_are_not_readable(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    async with notion_env(app_engine, valkey_box) as env:
        user, other = uuid4(), uuid4()
        await post(env, user, "key-1")
        (row,) = await stored(env, user)
        async with (
            env.engine.begin() as c
        ):  # a row copied to another user and key: the sealed AAD names scope and key
            await c.execute(
                sa.insert(tables.idempotency_keys).values(
                    scope=f"{other}:{row.scope.split(':', 1)[1]}",
                    key="stolen",
                    request_hash=row.request_hash,
                    status_code=200,
                    response=row.response,
                    created_at=env.clock.now(),
                )  # fmt: skip
            )
        r = await post(env, other, "stolen")
        assert r.status_code == 500 and r.json()["code"] == "INTERNAL"
        async with env.engine.begin() as c:
            await c.execute(
                sa.update(tables.idempotency_keys)
                .where(tables.idempotency_keys.c.scope == row.scope)
                .values(response={"junk": 1})
            )
        assert (await post(env, user, "key-1")).status_code == 500


async def test_reconnect_is_sealed_and_short_lived_too_and_other_post_routes_keep_the_defaults(
    app_engine: AsyncEngine, valkey_box: infra.ValkeySandbox
) -> None:
    from connector.api.idempotency import IdempotentRoute

    async with notion_env(app_engine, valkey_box) as env:
        user = uuid4()
        conn = await env.connect(user)
        env.clock.advance(hours=9)
        env.server.refresh_error = "invalid_grant"
        from connector.platform.errors import NeedsReauth

        with contextlib.suppress(NeedsReauth):
            await env.container.token_service.get_fresh_token(await env.record(conn))
        r = await post(env, user, "re-1", f"/connectors/v1/connections/{conn}/reconnect")
        assert r.status_code == 200
        rows = [x for x in await stored(env, user) if x.key == "re-1"]
        assert len(rows) == 1 and set(rows[0].response) == {"sealed", "key_id"}
        assert state_of(r.json()["authorize_url"]) not in json.dumps(rows[0].response)
        env.clock.advance(minutes=11)
        assert (
            await post(env, user, "re-1", f"/connectors/v1/connections/{conn}/reconnect")
        ).json() != r.json()
    # the default route class keeps 24 h and plain storage (used by approve and deny in Phase 9)
    assert IdempotentRoute.__mro__[1].__name__ == "_Route"
