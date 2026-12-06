"""Look at, replay or drop dead-lettered messages (`connector.dlq`).

    uv run python -m scripts.dlq list [--all]
    uv run python -m scripts.dlq replay <offset> [--partition N] [--keep]
    uv run python -m scripts.dlq drop <offset> [--partition N]

The tool keeps its own place in the topic (the consumer group `connector-dlq-tool`): `list` shows what is after it
(`--all` shows everything Kafka still holds). `replay` re-publishes the ORIGINAL payload to its ORIGINAL topic with its
original key, and `drop` gives up on a message; both then move the tool's place past that offset, so handle messages
oldest first. `replay --keep` re-publishes without moving the place. Messages show their error type and a short
error text, never the payload.
"""

import argparse
import asyncio
import sys

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.structs import OffsetAndMetadata

from connector.platform.kafka.dlq import replay_message
from connector.platform.kafka.producer import KafkaProducer
from connector.platform.kafka.schemas import DlqMessage
from connector.platform.kafka.topics import DLQ
from connector.platform.settings import get_settings

GROUP = "connector-dlq-tool"


async def open_consumer(partition: int | None) -> tuple[AIOKafkaConsumer, list[TopicPartition]]:
    consumer = AIOKafkaConsumer(
        bootstrap_servers=get_settings().KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    parts = await consumer.partitions_for_topic(DLQ) or set()
    tps = [TopicPartition(DLQ, p) for p in sorted(parts) if partition is None or p == partition]
    consumer.assign(tps)
    return consumer, tps


async def read_range(
    consumer: AIOKafkaConsumer, tps: list[TopicPartition], start: dict[TopicPartition, int]
) -> list[tuple[int, int, DlqMessage]]:
    ends = await consumer.end_offsets(tps)
    for tp in tps:
        consumer.seek(tp, start[tp])
    out: list[tuple[int, int, DlqMessage]] = []
    while any([await consumer.position(tp) < ends[tp] for tp in tps]):
        batch = await consumer.getmany(timeout_ms=1000)
        if not batch:
            break
        for tp, msgs in batch.items():
            for m in msgs:
                if m.offset < ends[tp]:
                    out.append((tp.partition, m.offset, DlqMessage.model_validate_json(m.value)))
    return out


async def cmd_list(show_all: bool) -> int:
    consumer, tps = await open_consumer(None)
    try:
        beginnings = await consumer.beginning_offsets(tps)
        start = {}
        for tp in tps:
            done = None if show_all else await consumer.committed(tp)
            start[tp] = max(done or 0, beginnings[tp])
        rows = await read_range(consumer, tps, start)
    finally:
        await consumer.stop()
    if not rows:
        print("the dead-letter queue is empty")
    for partition, offset, m in sorted(rows):
        print(
            f"partition={partition} offset={offset} topic={m.original_topic} key={m.key} attempts={m.attempts} "
            f"at={m.failed_at.isoformat()} error={m.error_type}: {m.error_message}"
        )
    return 0


async def cmd_act(action: str, offset: int, partition: int, keep: bool) -> int:
    consumer, tps = await open_consumer(partition)
    producer = KafkaProducer(get_settings().KAFKA_BOOTSTRAP_SERVERS, "connector-dlq-tool")
    try:
        if not tps:
            print(f"no such partition {partition}", file=sys.stderr)
            return 1
        tp = tps[0]
        rows = await read_range(consumer, tps, {tp: offset})
        found = [m for p, o, m in rows if o == offset and p == partition]
        if not found:
            print(f"no message at partition {partition} offset {offset}", file=sys.stderr)
            return 1
        if action == "replay":

            async def republish(topic: str, key: bytes | None, value: bytes) -> None:
                await (await producer.send(topic, key, value))

            await replay_message(found[0], republish)
            print(f"replayed to {found[0].original_topic} (key {found[0].key})")
        else:
            print("dropped (Kafka keeps the bytes until its retention removes them)")
        if not keep:
            await consumer.commit({tp: OffsetAndMetadata(offset + 1, "")})
        return 0
    finally:
        await producer.stop()
        await consumer.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    lst = sub.add_parser("list")
    lst.add_argument("--all", action="store_true")
    for name in ("replay", "drop"):
        p = sub.add_parser(name)
        p.add_argument("offset", type=int)
        p.add_argument("--partition", type=int, default=0)
        if name == "replay":
            p.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    if args.cmd == "list":
        return asyncio.run(cmd_list(args.all))
    return asyncio.run(cmd_act(args.cmd, args.offset, args.partition, getattr(args, "keep", False)))


if __name__ == "__main__":
    sys.exit(main())
