"""The one place aiokafka's producer is used: idempotent, acks=all, started on first use."""

import asyncio
from collections.abc import Mapping
from typing import Any

from aiokafka import AIOKafkaProducer


def to_kafka_headers(headers: Mapping[str, str | bytes]) -> list[tuple[str, bytes]]:
    return [(k, v if isinstance(v, bytes) else v.encode()) for k, v in headers.items()]


class KafkaProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str = "connector-service",
        *,
        request_timeout_ms: int = 10_000,
    ) -> None:
        self._kwargs: dict[str, Any] = {
            "bootstrap_servers": bootstrap_servers,
            "client_id": client_id,
            "enable_idempotence": True,
            "acks": "all",
            "linger_ms": 5,
            "request_timeout_ms": request_timeout_ms,
        }
        self._producer: AIOKafkaProducer | None = None

    async def ensure_started(self) -> None:
        """Start on first use. Raises (KafkaConnectionError) while the broker is unreachable; the next call retries."""
        if self._producer is not None:
            return
        producer = AIOKafkaProducer(**self._kwargs)
        await producer.start()  # on failure nothing is kept
        self._producer = producer

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    async def send(
        self,
        topic: str,
        key: bytes | None,
        value: bytes,
        headers: Mapping[str, str | bytes] | None = None,
    ) -> "asyncio.Future[Any]":
        """Queue a record; the returned future resolves once the broker acknowledged it."""
        await self.ensure_started()
        assert self._producer is not None
        future: asyncio.Future[Any] = await self._producer.send(
            topic, value=value, key=key, headers=to_kafka_headers(headers or {})
        )
        return future

    async def flush(self) -> None:
        if self._producer is not None:
            await self._producer.flush()
