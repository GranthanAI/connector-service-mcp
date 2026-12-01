"""The Kafka consumer framework and the user.deleted consumer on the shared broker, with throwaway topics
`conn_test_<hex>.user.deleted` and `conn_test_<hex>.connector.dlq` (the real topics are never touched)."""

import asyncio
import base64
import contextlib
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID, uuid4

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from pydantic import ValidationError

from connector.adapters.kafka.consumer import KafkaEventConsumer
from connector.adapters.kafka.dlq import replay_message
from connector.adapters.kafka.producer import KafkaProducer
from connector.adapters.kafka.schemas import DlqMessage, UserDeleted
from connector.adapters.kafka.user_consumer import decode_user_deleted, make_user_consumer
from tests.support import infra

BROKER = "127.0.0.1:9092"


@dataclass
class Topics:
    source: str
    dlq: str
    group: str


@pytest.fixture
async def topics() -> AsyncIterator[Topics]:
    prefix = infra.kafka_topic_prefix(infra.new_run_id())
    names = [prefix + "user.deleted", prefix + "connector.dlq"]
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    await admin.create_topics([NewTopic(n, num_partitions=1, replication_factor=1) for n in names])
    try:
        yield Topics(names[0], names[1], prefix + "group")
    finally:
        try:
            await admin.delete_topics(names)
        finally:
            await admin.close()


def auth_message(user_id: UUID | str | None = None, event_id: str | None = None) -> dict[str, str]:
    """Exactly what auth-service's user_deleted_event builds: no correlation_id, no producer, a Z timestamp."""
    return {
        "event_type": "user.deleted",
        "schema_version": "1.0",
        "event_id": event_id or str(uuid4()),
        "occurred_at": "2026-12-01T09:30:15Z",
        "user_id": str(user_id or uuid4()),
    }


async def publish(topic: str, key: str | None, value: bytes) -> None:
    producer = KafkaProducer(BROKER)
    try:
        future = await producer.send(topic, key.encode() if key else None, value)
        await future
    finally:
        await producer.stop()


async def read_dlq(topic: str, expected: int, timeout: float = 30.0) -> list[DlqMessage]:
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=BROKER, group_id=None, auto_offset_reset="earliest"
    )
    await consumer.start()
    out: list[DlqMessage] = []
    try:
        deadline = time.monotonic() + timeout
        while len(out) < expected and time.monotonic() < deadline:
            for msgs in (await consumer.getmany(timeout_ms=500)).values():
                out.extend(DlqMessage.model_validate_json(m.value) for m in msgs)
        await asyncio.sleep(0.3)  # a surplus message would arrive here
        for msgs in (await consumer.getmany(timeout_ms=300)).values():
            out.extend(DlqMessage.model_validate_json(m.value) for m in msgs)
    finally:
        await consumer.stop()
    return out


async def committed(t: Topics) -> int | None:
    consumer = AIOKafkaConsumer(
        bootstrap_servers=BROKER, group_id=t.group, enable_auto_commit=False
    )
    await consumer.start()
    try:
        tp = TopicPartition(t.source, 0)
        consumer.assign([tp])
        return await consumer.committed(tp)
    finally:
        await consumer.stop()


async def until(condition: Callable[[], Awaitable[bool] | bool], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = condition()
        if (await result) if asyncio.iscoroutine(result) else result:
            return
        await asyncio.sleep(0.1)
    raise AssertionError("condition not reached in time")


@contextlib.asynccontextmanager
async def running(consumer: KafkaEventConsumer) -> AsyncIterator[asyncio.Event]:  # type: ignore[type-arg]
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    try:
        yield stop
    finally:
        stop.set()
        await asyncio.wait_for(task, 10)


def consumer_for(t: Topics, handler, producer: KafkaProducer, **kw):  # type: ignore[no-untyped-def]
    return KafkaEventConsumer(
        bootstrap_servers=BROKER,
        client_id="test",
        topics=[t.source],
        group_id=t.group,
        decoder=decode_user_deleted,
        handler=handler,
        producer=producer,
        dlq_topic=t.dlq,
        **kw,
    )


async def test_a_handler_that_always_fails_ends_in_the_dlq_after_five_attempts_and_the_offset_moves_on(
    topics: Topics,
) -> None:
    seen: list[str] = []

    async def handler(event: UserDeleted) -> None:
        seen.append(event.event_id)
        if event.event_id == "poison":
            raise RuntimeError("handler exploded")

    producer = KafkaProducer(BROKER)
    bad = auth_message(event_id="poison")
    good = auth_message(event_id="fine")
    await publish(topics.source, bad["user_id"], json.dumps(bad).encode())
    await publish(topics.source, good["user_id"], json.dumps(good).encode())
    try:
        consumer = consumer_for(topics, handler, producer, backoff=(0.01,) * 5)
        async with running(consumer):
            await until(lambda: seen.count("fine") == 1)
            await until(lambda: True)
        assert seen.count("poison") == 5  # five attempts, then parked
        (parked,) = await read_dlq(topics.dlq, 1)
        assert parked.attempts == 5 and parked.original_topic == topics.source
        assert parked.partition == 0 and parked.offset == 0 and parked.key == bad["user_id"]
        assert (
            json.loads(base64.b64decode(parked.payload_b64)) == bad
        )  # the original bytes, for replay
        assert parked.error_type == "RuntimeError" and len(parked.error_message) <= 300
        assert await committed(topics) == 2  # past the parked message and the good one
    finally:
        await producer.stop()


async def test_undecodable_messages_are_parked_at_once_without_retries_and_without_leaking_values(
    topics: Topics,
) -> None:
    calls = 0

    async def handler(event: UserDeleted) -> None:
        nonlocal calls
        calls += 1

    bad_id = auth_message(user_id="not-a-uuid-SECRET-VALUE")
    wrong_type = {**auth_message(), "event_type": "something.else"}
    producer = KafkaProducer(BROKER)
    for key, raw in (
        (None, b"{this is not json SECRET-VALUE"),
        ("k", json.dumps(bad_id).encode()),
        ("k", json.dumps(wrong_type).encode()),
    ):
        await publish(topics.source, key, raw)
    try:
        started = time.monotonic()
        consumer = consumer_for(
            topics, handler, producer, backoff=(600.0,) * 5
        )  # a retry would never finish
        async with running(consumer):
            parked = await read_dlq(topics.dlq, 3)
        assert len(parked) == 3 and calls == 0
        assert {p.attempts for p in parked} == {1}
        assert all(
            "SECRET-VALUE" not in p.error_message for p in parked
        )  # field names and kinds only
        assert any("user_id" in p.error_message for p in parked)
        assert time.monotonic() - started < 60
        assert await committed(topics) == 3
    finally:
        await producer.stop()


async def test_auth_services_exact_message_decodes_and_reaches_the_purge(topics: Topics) -> None:
    message = auth_message()
    event = decode_user_deleted("user.deleted", json.dumps(message).encode())
    assert event.user_id == UUID(message["user_id"]) and event.event_id == message["event_id"]
    assert event.correlation_id is None and event.producer is None
    with pytest.raises(ValidationError):
        decode_user_deleted("user.deleted", b'{"event_type": "user.deleted"}')  # no user id

    calls: list[tuple[UUID, str]] = []

    class FakePurge:
        async def __call__(self, user_id: UUID, event_id: str) -> None:
            calls.append((user_id, event_id))

    producer = KafkaProducer(BROKER)
    await publish(topics.source, message["user_id"], json.dumps(message).encode())
    try:
        consumer = make_user_consumer(
            FakePurge(),  # type: ignore[arg-type]
            bootstrap_servers=BROKER,
            producer=producer,
            group_id=topics.group,
            topic=topics.source,
            dlq_topic=topics.dlq,
        )
        async with running(consumer):
            await until(lambda: len(calls) == 1)
        assert calls == [(UUID(message["user_id"]), message["event_id"])]
        assert await read_dlq(topics.dlq, 0, timeout=1) == []
    finally:
        await producer.stop()


async def test_shutdown_during_a_backoff_sleep_stops_within_two_seconds_and_keeps_the_message(
    topics: Topics,
) -> None:
    attempts: list[int] = []

    async def handler(event: UserDeleted) -> None:
        attempts.append(1)
        raise RuntimeError("fails")

    producer = KafkaProducer(BROKER)
    message = auth_message()
    await publish(topics.source, message["user_id"], json.dumps(message).encode())
    consumer = consumer_for(topics, handler, producer, backoff=(30.0,) * 5)
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    try:
        await until(lambda: len(attempts) == 1)  # now sleeping 30 s
        started = time.monotonic()
        stop.set()
        await asyncio.wait_for(task, 2)
        assert time.monotonic() - started < 2
        assert len(attempts) == 1
        assert await committed(topics) in (
            None,
            0,
        )  # not committed: it is redelivered after the restart
        assert await read_dlq(topics.dlq, 0, timeout=1) == []
    finally:
        stop.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(task, 5)
        await producer.stop()


async def test_a_parked_message_can_be_replayed_to_its_original_topic(topics: Topics) -> None:
    async def handler(event: UserDeleted) -> None:
        raise RuntimeError("fails")

    producer = KafkaProducer(BROKER)
    message = auth_message()
    payload = json.dumps(message).encode()
    await publish(topics.source, message["user_id"], payload)
    try:
        async with running(consumer_for(topics, handler, producer, backoff=(0.01,) * 5)):
            (parked,) = await read_dlq(topics.dlq, 1)

        async def republish(topic: str, key: bytes | None, value: bytes) -> None:
            await publish(topic, key.decode() if key else None, value)

        await replay_message(parked, republish)
        reader = AIOKafkaConsumer(
            topics.source, bootstrap_servers=BROKER, group_id=None, auto_offset_reset="earliest"
        )
        await reader.start()
        try:
            got = []
            deadline = time.monotonic() + 20
            while len(got) < 2 and time.monotonic() < deadline:
                for msgs in (await reader.getmany(timeout_ms=500)).values():
                    got.extend(msgs)
        finally:
            await reader.stop()
        assert [m.value for m in got] == [
            payload,
            payload,
        ]  # the original and the replay, byte for byte
        assert got[1].key == message["user_id"].encode()
    finally:
        await producer.stop()
