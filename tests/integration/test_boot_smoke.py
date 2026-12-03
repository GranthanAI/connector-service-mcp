"""Boots the REAL API (uvicorn) and the REAL worker as subprocesses, on random ports, against a throwaway database, the
shared Valkey, a throwaway Kafka topic and the fake billing gRPC server. This is the test that catches what in-process
tests cannot: anything that only breaks when the app is imported before the event loop exists (the P7 gRPC channel bug
returned 500 from GET /apps under uvicorn and no other test saw it).

Slow (about 30 s), so it is marked `smoke`: run it once per phase and in CI.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from tests.fakes.fake_billing_grpc import FakeBilling
from tests.support import infra
from tests.support.containers import ADMIN_TOKEN, GATEWAY_SECRET, LLM_TOKEN

pytestmark = pytest.mark.smoke
ROOT = Path(__file__).resolve().parents[2]
BROKER = "127.0.0.1:9092"
STOP_WITHIN_S = 20.0


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class Stack:
    api_url: str
    worker_url: str
    api: subprocess.Popen[bytes]
    worker: subprocess.Popen[bytes]
    user: str
    logs: dict[str, Path]


def stop_process(proc: subprocess.Popen[bytes]) -> int | None:
    """A polite stop: CTRL_BREAK to the process group on Windows, SIGTERM elsewhere. Returns the exit code."""
    if proc.poll() is not None:
        return proc.returncode
    if sys.platform == "win32":
        proc.send_signal(signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
    else:
        proc.send_signal(signal.SIGTERM)
    try:
        return proc.wait(timeout=STOP_WITHIN_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)
        return None


async def wait_ready(url: str, proc: subprocess.Popen[bytes], timeout: float = 90.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=3) as client:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"process exited early with {proc.returncode}")
            try:
                if (await client.get(f"{url}/readyz")).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.5)
    raise AssertionError(f"{url}/readyz not 200 in {timeout} s")


@pytest.fixture
async def stack(migrated_db: infra.TestDatabase, tmp_path: Path) -> AsyncIterator[Stack]:
    run_id = infra.new_run_id()
    prefix = infra.kafka_topic_prefix(run_id)
    topic = prefix + "user.deleted"
    dlq = prefix + "connector.dlq"
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    await admin.start()
    await admin.create_topics(
        [NewTopic(n, num_partitions=1, replication_factor=1) for n in (topic, dlq)]
    )
    billing = FakeBilling()
    await billing.start()
    api_port, worker_port = free_port(), free_port()
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / "src"),
        "ENV": "dev",
        "DATABASE_URL": migrated_db.app_url,
        "MIGRATION_DATABASE_URL": migrated_db.migrator_url,
        "VALKEY_URL": infra.VALKEY_TEST_URL,
        "KAFKA_BOOTSTRAP_SERVERS": BROKER,
        "KAFKA_USER_CONSUMER_GROUP": prefix + "group",
        "KAFKA_USER_DELETED_TOPIC": topic,
        "KAFKA_DLQ_TOPIC": dlq,
        "BILLING_GRPC_TARGET": f"127.0.0.1:{billing.port}",
        "GATEWAY_SHARED_SECRET": GATEWAY_SECRET,
        "INTERNAL_SERVICE_TOKENS": f"llm:{LLM_TOKEN},admin:{ADMIN_TOKEN}",
        "WORKER_HEALTH_PORT": str(worker_port),
        "WORKER_HEALTH_HOST": "127.0.0.1",
        "PROMETHEUS_MULTIPROC_DIR": "",
        "PYTHONUNBUFFERED": "1",
    }
    env.pop("PROMETHEUS_MULTIPROC_DIR")
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0  # type: ignore[attr-defined]
    logs = {"api": tmp_path / "api.log", "worker": tmp_path / "worker.log"}
    api = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "connector.main_api:app", "--host", "127.0.0.1", "--port", str(api_port)],
        cwd=ROOT, env=env, stdout=logs["api"].open("wb"), stderr=subprocess.STDOUT, creationflags=flags,
    )  # fmt: skip
    worker = subprocess.Popen(
        [sys.executable, "-m", "connector.main_worker"],
        cwd=ROOT, env=env, stdout=logs["worker"].open("wb"), stderr=subprocess.STDOUT, creationflags=flags,
    )  # fmt: skip
    user = str(uuid4())
    s = Stack(
        f"http://127.0.0.1:{api_port}", f"http://127.0.0.1:{worker_port}", api, worker, user, logs
    )
    try:
        yield s
    finally:
        for proc in (api, worker):
            stop_process(proc)
        await billing.stop()
        try:
            await admin.delete_topics([topic, dlq])
        finally:
            await admin.close()
        # keys the app wrote for the user it served (it has no namespace setting; the sandbox cleanup is by user id)
        import redis.asyncio as redis_asyncio

        client = redis_asyncio.Redis.from_url(infra.VALKEY_TEST_URL)
        try:
            async for key in client.scan_iter(match=f"*{user}*", count=200):
                await client.delete(key)
        finally:
            await client.aclose()


def tail(path: Path, n: int = 15) -> str:
    try:
        return "\n".join(path.read_text(errors="replace").splitlines()[-n:])
    except OSError:
        return ""


async def test_the_real_processes_boot_serve_and_stop_cleanly(stack: Stack) -> None:
    try:
        await wait_ready(stack.api_url, stack.api)
        await wait_ready(stack.worker_url, stack.worker)
    except AssertionError as exc:
        pytest.fail(
            f"{exc}\n--- api log\n{tail(stack.logs['api'])}\n--- worker log\n{tail(stack.logs['worker'])}"
        )

    async with httpx.AsyncClient(timeout=20) as client:
        # the public route through the gateway's secret: this is the call that returned 500 under uvicorn in P7
        r = await client.get(
            f"{stack.api_url}/connectors/v1/apps",
            headers={"X-Gateway-Secret": GATEWAY_SECRET, "X-User-Id": stack.user},
        )
        assert r.status_code == 200, r.text
        body = r.json()
        assert {a["app_id"] for a in body["apps"]} >= {"github", "notion"}
        assert all(a["status"] == "not_connected" for a in body["apps"])
        assert (
            body["connections_allowed"] == 5 and body["limits_known"] is True
        )  # the fake billing answered

        # the internal route with the llm token
        r = await client.post(
            f"{stack.api_url}/internal/v1/tools/list",
            headers={"Authorization": f"Bearer {LLM_TOKEN}"},
            json={"user_id": stack.user},
        )
        assert r.status_code == 200 and r.json()["tools"] == []
        assert (await client.get(f"{stack.api_url}/internal/v1/tools/list")).status_code in (
            401,
            405,
        )

        # the worker's own port
        assert (await client.get(f"{stack.worker_url}/healthz")).status_code == 200
        ready = await client.get(f"{stack.worker_url}/readyz")
        assert ready.status_code == 200 and ready.json()["details"]["outbox_relay"] == "ok"
        assert "connector_connections" in (await client.get(f"{stack.worker_url}/metrics")).text

    started = time.monotonic()
    api_code, worker_code = stop_process(stack.api), stop_process(stack.worker)
    assert time.monotonic() - started < STOP_WITHIN_S + 5
    # uvicorn finishes its graceful shutdown and then re-raises the signal it was stopped with, so its exit status is the
    # signal's (3 on Windows after Ctrl+Break, -15 after SIGTERM); the log proves the shutdown itself was clean.
    assert api_code in (0, 3, -signal.SIGTERM), f"api exit {api_code}\n{tail(stack.logs['api'])}"
    assert "Application shutdown complete" in stack.logs["api"].read_text(errors="replace")
    assert worker_code == 0, f"worker exit {worker_code}\n{tail(stack.logs['worker'])}"
