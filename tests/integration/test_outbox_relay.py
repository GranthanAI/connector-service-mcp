"""The outbox relay against the shared Kafka, with throwaway topics `conn_test_<hex>.connector.*`."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.platform import events
from connector.platform.db import tables
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.kafka.codec import EventCodec
from connector.platform.kafka.outbox_relay import OutboxRelay
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.topics import PRODUCED_TOPICS
from tests.support import infra
from tests.support.clock import FrozenClock

BROKER = "127.0.0.1:9092"
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


@pytest.fixture
async def topics() -> AsyncIterator[str]:
    """A throwaway prefix whose topics exist for the test and are deleted afterwards."""
    prefix = infra.kafka_topic_prefix(infra.new_run_id())
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    names = [prefix + t for t in PRODUCED_TOPICS]
    await admin.create_topics([NewTopic(n, num_partitions=2, replication_factor=1) for n in names])
    try:
        yield prefix
    finally:
        try:
            await admin.delete_topics(names)
        finally:
            await admin.close()


async def add_events(engine: AsyncEngine, prefix: str, n: int) -> list[UUID]:
    ids = []
    async with SqlUnitOfWork(engine, codec=EventCodec(prefix)) as uow:
        for i in range(n):
            event_id = uuid4()
            ids.append(event_id)
            await uow.outbox.enqueue(
                events.connected(
                    event_id=event_id,
                    now=NOW,
                    correlation_id=f"corr-{i}",
                    user_id=UUID(int=1 + i % 3),
                    app_id="github",
                    connection_id=uuid4(),
                    reconnect=bool(i % 2),
                )
            )
        await uow.commit()
    return ids


async def unsent(engine: AsyncEngine, prefix: str) -> int:
    async with engine.connect() as c:
        q = sa.select(sa.func.count()).where(
            tables.outbox.c.published_at.is_(None), tables.outbox.c.topic.like(prefix + "%")
        )
        return int((await c.execute(q)).scalar_one())


async def read_all(prefix: str, expected: int, timeout: float = 20.0):  # type: ignore[no-untyped-def]
    consumer = AIOKafkaConsumer(
        prefix + "connector.connected",
        bootstrap_servers=BROKER,
        group_id=None,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    got = []
    try:
        deadline = asyncio.get_running_loop().time() + timeout
        while len(got) < expected and asyncio.get_running_loop().time() < deadline:
            batch = await consumer.getmany(timeout_ms=500)
            for msgs in batch.values():
                got.extend(msgs)
        await asyncio.sleep(0.5)  # a duplicate would arrive here
        for msgs in (await consumer.getmany(timeout_ms=500)).values():
            got.extend(msgs)
    finally:
        await consumer.stop()
    return got


def relay(engine: AsyncEngine, producer: KafkaProducer, prefix: str, **kw):  # type: ignore[no-untyped-def]
    return OutboxRelay(
        lambda: SqlUnitOfWork(engine, codec=EventCodec(prefix)), producer, FrozenClock(NOW), **kw
    )


async def drain(*relays: OutboxRelay) -> int:
    sent = 0
    while True:
        counts = await asyncio.gather(*(r.relay_once() for r in relays))
        sent += sum(counts)
        if sum(counts) == 0:
            return sent


async def test_a_row_reaches_the_topic_exactly_once_even_with_two_relays(
    app_engine: AsyncEngine, topics: str
) -> None:
    ids = await add_events(app_engine, topics, 45)
    p1, p2 = KafkaProducer(BROKER), KafkaProducer(BROKER)
    try:
        sent = await drain(
            relay(app_engine, p1, topics, batch_size=10),
            relay(app_engine, p2, topics, batch_size=10),
        )
    finally:
        await p1.stop()
        await p2.stop()
    assert sent == 45 and await unsent(app_engine, topics) == 0
    messages = await read_all(topics, 45)
    assert len(messages) == 45  # not 46+: nothing was published twice
    bodies = [json.loads(m.value) for m in messages]
    assert sorted(b["event_id"] for b in bodies) == sorted(str(i) for i in ids)


async def test_envelope_key_and_headers(app_engine: AsyncEngine, topics: str) -> None:
    (event_id,) = await add_events(app_engine, topics, 1)
    producer = KafkaProducer(BROKER)
    try:
        assert await relay(app_engine, producer, topics).relay_once() == 1
    finally:
        await producer.stop()
    (msg,) = await read_all(topics, 1)
    body = json.loads(msg.value)
    assert msg.key == str(UUID(int=1)).encode() == body["user_id"].encode()
    assert body["event_type"] == "connector.connected" and body["schema_version"] == "1.0"
    assert body["producer"] == "connector-service" and body["event_id"] == str(event_id)
    assert body["correlation_id"] == "corr-0" and body["occurred_at"].startswith(
        "2026-12-01T12:00:00"
    )
    assert set(body) == {"event_type", "schema_version", "event_id", "occurred_at", "correlation_id", "producer",
                         "user_id", "app_id", "connection_id", "reconnect"}  # fmt: skip
    headers = {k: v.decode() for k, v in msg.headers}
    assert headers == {
        "event_type": "connector.connected",
        "event_id": str(event_id),
        "correlation_id": "corr-0",
    }


async def test_broker_down_keeps_rows_unsent_and_they_go_out_when_it_returns(
    app_engine: AsyncEngine, topics: str
) -> None:
    await add_events(app_engine, topics, 5)
    dead = KafkaProducer(
        "127.0.0.1:1", request_timeout_ms=1000
    )  # a closed port, not the shared broker
    with pytest.raises(Exception):  # noqa: B017
        await asyncio.wait_for(relay(app_engine, dead, topics).relay_once(), 30)
    assert await unsent(app_engine, topics) == 5  # rolled back: nothing marked sent
    good = KafkaProducer(BROKER)
    try:
        assert await relay(app_engine, good, topics).relay_once() == 5
    finally:
        await good.stop()
    assert await unsent(app_engine, topics) == 0
    assert len(await read_all(topics, 5)) == 5


async def test_the_run_loop_backs_off_on_a_broker_error_and_stops_promptly(
    app_engine: AsyncEngine, topics: str
) -> None:
    await add_events(app_engine, topics, 2)
    dead = KafkaProducer("127.0.0.1:1", request_timeout_ms=500)
    stop = asyncio.Event()
    task = asyncio.create_task(relay(app_engine, dead, topics, max_backoff=2.0).run(stop))
    await asyncio.sleep(3)
    assert not task.done()  # the loop survived the errors
    stop.set()
    await asyncio.wait_for(task, 15)
    assert await unsent(app_engine, topics) == 2
    # leave nothing behind for other tests in this database
    good = KafkaProducer(BROKER)
    try:
        await drain(relay(app_engine, good, topics))
    finally:
        await good.stop()


async def test_events_are_validated_against_the_strict_schema(app_engine: AsyncEngine) -> None:
    bad = events.OutboxEvent(
        events.CONNECTED,
        UUID(int=1),
        uuid4(),
        NOW,
        None,
        {"user_id": UUID(int=1), "app_id": "github", "oops": 1},
    )
    async with SqlUnitOfWork(app_engine) as uow:
        with pytest.raises(Exception):  # noqa: B017  (pydantic: extra field and missing fields)
            await uow.outbox.enqueue(bad)
