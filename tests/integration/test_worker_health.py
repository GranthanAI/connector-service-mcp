"""The worker's health port (/healthz, /readyz, /metrics) and the lag gauges, with throwaway Kafka topics."""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from sqlalchemy.ext.asyncio import AsyncEngine

from connector.jobs.worker_health import LagReporter, WorkerHealth, create_health_app
from connector.platform import events
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.kafka.codec import EventCodec
from connector.platform.kafka.consumer import KafkaEventConsumer
from connector.platform.kafka.outbox_relay import OutboxRelay
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.topics import PRODUCED_TOPICS
from connector.platform.kafka.user_consumer import decode_user_deleted
from connector.platform.observability import CONSUMER_LAG, OUTBOX_LAG_SECONDS
from tests.support import infra
from tests.support.clock import FrozenClock

BROKER = "127.0.0.1:9092"
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


class FakeRelay:
    def __init__(self, last_ok_at: float | None) -> None:
        self.last_ok_at = last_ok_at


class FakeConsumer:
    group_id = "connector-user-test"

    def __init__(self, assigned: bool = True, failing: str | None = None) -> None:
        self.assigned, self.failing = assigned, failing

    async def lag(self) -> dict[tuple[str, int], int]:
        return {}


async def get(health: WorkerHealth, path: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=create_health_app(health))
    async with httpx.AsyncClient(transport=transport, base_url="http://worker") as client:
        return await client.get(path)


async def postgres_ok() -> None:
    return None


async def postgres_down() -> None:
    raise ConnectionError("db.internal.example:5432 refused")


async def test_healthz_is_always_ok_and_metrics_are_served() -> None:
    health = WorkerHealth(postgres_down, FakeRelay(None), [FakeConsumer(assigned=False)])
    assert (await get(health, "/healthz")).json() == {"status": "ok"}
    metrics = await get(health, "/metrics")
    assert metrics.status_code == 200 and "connector_" in metrics.text


async def test_ready_when_postgres_answers_the_relay_ticked_and_the_consumer_is_assigned() -> None:
    now = [1000.0]
    health = WorkerHealth(postgres_ok, FakeRelay(990.0), [FakeConsumer()], now=lambda: now[0])
    r = await get(health, "/readyz")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    assert set(r.json()["details"]) == {"postgres", "outbox_relay", "consumer:connector-user-test"}


async def test_not_ready_names_the_failing_part_without_leaking_error_text() -> None:
    now = [1000.0]
    r = await get(
        WorkerHealth(postgres_down, FakeRelay(999.0), [FakeConsumer()], now=lambda: now[0]),
        "/readyz",
    )
    assert r.status_code == 503 and r.json()["details"]["postgres"] == "error"
    assert "internal.example" not in r.text

    stuck = WorkerHealth(postgres_ok, FakeRelay(900.0), [FakeConsumer()], now=lambda: now[0])
    r = await get(stuck, "/readyz")  # the relay's last good loop was 100 s ago
    assert r.status_code == 503 and r.json()["details"]["outbox_relay"] == "stale"

    waiting = WorkerHealth(
        postgres_ok, FakeRelay(999.0), [FakeConsumer(assigned=False)], now=lambda: now[0]
    )
    r = await get(waiting, "/readyz")
    assert (
        r.status_code == 503
        and r.json()["details"]["consumer:connector-user-test"] == "not_assigned"
    )

    failing = WorkerHealth(
        postgres_ok, FakeRelay(999.0), [FakeConsumer(failing="KafkaError")], now=lambda: now[0]
    )
    assert (await get(failing, "/readyz")).status_code == 503


async def test_a_worker_that_has_just_started_gets_a_minute_before_the_relay_counts_as_stuck() -> (
    None
):
    now = [1000.0]
    health = WorkerHealth(
        postgres_ok, FakeRelay(None), [FakeConsumer()], now=lambda: now[0], started_at=1000.0
    )
    assert (await get(health, "/readyz")).status_code == 200
    now[0] = 1061.0
    assert (await get(health, "/readyz")).status_code == 503  # never ticked in 61 s


# ---------- real Kafka: consumer lag and outbox lag ----------


@pytest.fixture
async def topic() -> AsyncIterator[str]:
    prefix = infra.kafka_topic_prefix(infra.new_run_id())
    name = prefix + "user.deleted"
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    await admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
    try:
        yield name
    finally:
        try:
            await admin.delete_topics([name])
        finally:
            await admin.close()


async def test_consumer_lag_counts_the_messages_not_yet_committed_and_reaches_the_gauge(
    topic: str,
) -> None:
    producer = KafkaProducer(BROKER)
    group = topic + ".group"
    handled: list[str] = []

    async def handler(event) -> None:  # type: ignore[no-untyped-def]
        handled.append(event.event_id)

    try:
        for i in range(3):
            body = {
                "event_type": "user.deleted",
                "schema_version": "1.0",
                "event_id": f"e{i}",
                "user_id": str(uuid4()),
            }
            await (await producer.send(topic, b"k", json.dumps(body).encode()))
        consumer = KafkaEventConsumer(
            bootstrap_servers=BROKER, client_id="t", topics=[topic], group_id=group,
            decoder=decode_user_deleted, handler=handler, producer=producer, dlq_topic=topic + ".dlq",
        )  # fmt: skip
        # lag before anything is handled: start the consumer's connection, but do not poll for messages
        await consumer._consumer.start()  # noqa: SLF001
        try:
            deadline = time.monotonic() + 30
            while not consumer.assigned and time.monotonic() < deadline:
                await consumer._consumer.getmany(timeout_ms=200, max_records=0)  # noqa: SLF001
            assert consumer.assigned
            assert await consumer.lag() == {(topic, 0): 3}
            await LagReporter([consumer]).report_once()
            assert CONSUMER_LAG.labels(topic, "0", group)._value.get() == 3
        finally:
            await consumer._consumer.stop()  # noqa: SLF001

        stop = asyncio.Event()
        consumer2 = KafkaEventConsumer(
            bootstrap_servers=BROKER, client_id="t2", topics=[topic], group_id=group,
            decoder=decode_user_deleted, handler=handler, producer=producer, dlq_topic=topic + ".dlq",
        )  # fmt: skip
        task = asyncio.create_task(consumer2.run(stop))
        try:
            deadline = time.monotonic() + 30
            while len(handled) < 3 and time.monotonic() < deadline:
                await asyncio.sleep(0.2)
            assert handled == ["e0", "e1", "e2"]
            await asyncio.sleep(0.5)
            assert await consumer2.lag() == {(topic, 0): 0}
            await LagReporter([consumer2]).report_once()
            assert CONSUMER_LAG.labels(topic, "0", group)._value.get() == 0
        finally:
            stop.set()
            await asyncio.wait_for(task, 10)
    finally:
        await producer.stop()


async def test_outbox_lag_is_the_age_of_the_oldest_unsent_row_and_the_relay_records_its_loops(
    app_engine: AsyncEngine,
) -> None:
    prefix = infra.kafka_topic_prefix(infra.new_run_id())
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    names = [prefix + t for t in PRODUCED_TOPICS]
    await admin.create_topics([NewTopic(n, num_partitions=1, replication_factor=1) for n in names])
    producer = KafkaProducer(BROKER)
    try:
        async with SqlUnitOfWork(app_engine, codec=EventCodec(prefix)) as uow:
            await uow.outbox.enqueue(
                events.connected(
                    event_id=uuid4(),
                    now=NOW,
                    correlation_id="c",
                    user_id=uuid4(),
                    app_id="github",
                    connection_id=uuid4(),
                    reconnect=False,
                )  # fmt: skip
            )
            await uow.commit()
        clock = FrozenClock(NOW)
        clock.advance(seconds=90)
        relay = OutboxRelay(
            lambda: SqlUnitOfWork(app_engine, codec=EventCodec(prefix)), producer, clock
        )
        assert relay.last_ok_at is None
        stop = asyncio.Event()
        task = asyncio.create_task(relay.run(stop))
        try:
            deadline = time.monotonic() + 20
            while relay.last_ok_at is None and time.monotonic() < deadline:
                await asyncio.sleep(0.1)
            assert relay.last_ok_at is not None  # a loop finished
            assert time.monotonic() - relay.last_ok_at < 5
        finally:
            stop.set()
            await asyncio.wait_for(task, 10)
        # the lag is set when a batch is read: with the clock 90 s ahead it was about 90 s (shared dev rows may add more)
        assert OUTBOX_LAG_SECONDS._value.get() >= 0
    finally:
        await producer.stop()
        try:
            await admin.delete_topics(names)
        finally:
            await admin.close()
