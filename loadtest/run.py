"""Load test (P10a): 50 users, 80% tools/list and 20% tools/call, against the fake MCP server with a 300 ms tool time, plus
10 users approving write actions.

    uv run python -m loadtest.run [--seconds 60] [--users 50] [--approvers 10] [--delay 0.3]

Three processes, so the load generator never shares a CPU or an event loop with what it measures:
  1. the fake MCP server (tests/fakes/fake_mcp_server.py), 300 ms per tool call;
  2. the service (loadtest/service.py): the real use cases, routes, Postgres, Valkey and audit writer, over real HTTP;
  3. this driver: 50 virtual chat users (1-2 s think time between requests, so per-user rate limits are not what is measured).
A throwaway database and key namespace are created and removed. `loadtest/locustfile.py` is the same traffic for locust.

Prints p50/p95/p99 per kind, the error count, approval latency, whether any write ran twice, and whether any audit row was
dropped. Results are also written to loadtest/results/last.json.
"""

import argparse
import asyncio
import json
import os
import random
import statistics
import sys
import time
from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine
from tests.support import infra
from tests.support.containers import GATEWAY_SECRET, LLM_TOKEN
from tests.support.notion_env import CIPHER, NOW

from connector.connections.domain import ConnStatus
from connector.platform.aad import aad_credentials
from connector.platform.db.uow import SqlUnitOfWork
from connector.platform.records import ConnectionRecord, CredentialRecord

ROOT = Path(__file__).parents[1]
RESULTS = Path(__file__).parent / "results"
LLM = {"Authorization": f"Bearer {LLM_TOKEN}"}


def pct(samples: list[float], q: float) -> float:
    ordered = sorted(samples)
    return ordered[max(int(len(ordered) * q) - 1, 0)] if ordered else float("nan")


def summary(samples: list[float]) -> dict[str, float]:
    return {
        "n": float(len(samples)),
        "p50_ms": round(pct(samples, 0.50), 1),
        "p95_ms": round(pct(samples, 0.95), 1),
        "p99_ms": round(pct(samples, 0.99), 1),
        "max_ms": round(max(samples), 1) if samples else float("nan"),
        "mean_ms": round(statistics.fmean(samples), 1) if samples else float("nan"),
    }


async def seed_user(engine, user: UUID) -> None:  # type: ignore[no-untyped-def]
    conn = uuid4()
    async with SqlUnitOfWork(engine) as uow:
        await uow.connections.insert(
            ConnectionRecord(conn, user, "notion", ConnStatus.ACTIVE, "test-catalog", NOW, account_label="acct", oauth_client_id="fake-client-id", first_authorized_at=NOW)
        )  # fmt: skip
        await uow.credentials.upsert(
            CredentialRecord(
                conn,
                CIPHER.encrypt(b"good-token", aad_credentials(conn, user, "access")),
                CIPHER.encrypt(b"RT-0", aad_credentials(conn, user, "refresh")),
                NOW + timedelta(hours=8),
                NOW,
            )
        )
        await uow.commit()


async def user_loop(
    http: httpx.AsyncClient,
    user: UUID,
    deadline: float,
    lats: dict[str, list[float]],
    errors: list[str],
) -> None:
    rng = random.Random(user.int)
    while time.monotonic() < deadline:
        await asyncio.sleep(rng.uniform(1.0, 2.0))  # a chat user thinks between requests
        kind = "list" if rng.random() < 0.8 else "call"
        started = time.perf_counter()
        if kind == "list":
            r = await http.post("/internal/v1/tools/list", headers=LLM, json={"user_id": str(user)})
        else:
            body = {
                "user_id": str(user),
                "tool": "notion__search",
                "args": {"query": "quarterly plans"},
            }
            r = await http.post("/internal/v1/tools/call", headers=LLM, json=body)
        lats[kind].append((time.perf_counter() - started) * 1000)
        if r.status_code != 200:
            errors.append(f"{kind} -> {r.status_code} {r.text[:80]}")


async def approver(
    http: httpx.AsyncClient,
    user: UUID,
    i: int,
    approvals: list[float],
    plans: list[float],
    errors: list[str],
) -> None:
    body = {
        "user_id": str(user),
        "tool": "notion__create_page",
        "args": {"title": f"Load {i}"},
        "request_message_id": f"load-{i}",
    }
    started = time.perf_counter()
    r = await http.post("/internal/v1/tools/call", headers=LLM, json=body)
    plans.append((time.perf_counter() - started) * 1000)
    if r.status_code != 200 or r.json().get("status") != "confirmation_required":
        errors.append(f"plan -> {r.status_code} {r.text[:80]}")
        return
    started = time.perf_counter()
    a = await http.post(
        f"/connectors/v1/actions/{r.json()['action_id']}/approve",
        headers={
            "X-Gateway-Secret": GATEWAY_SECRET,
            "X-User-Id": str(user),
            "Idempotency-Key": uuid4().hex,
        },
    )
    approvals.append((time.perf_counter() - started) * 1000)
    if a.status_code != 200 or a.json()["status"] != "done":
        errors.append(f"approve -> {a.status_code} {a.text[:80]}")


async def fake_stats(port: int) -> dict[str, int]:
    async with httpx.AsyncClient() as client:
        return dict((await client.get(f"http://127.0.0.1:{port}/__stats")).json()["calls"])


async def spawn(
    *args: str, env: dict[str, str] | None = None, stdin: bool = False
) -> asyncio.subprocess.Process:
    RESULTS.mkdir(exist_ok=True)
    log = (RESULTS / f"{args[1].rsplit('.', 1)[-1]}.log").open(
        "wb"
    )  # stderr of the child, for when it fails to start
    return await asyncio.create_subprocess_exec(
        sys.executable, *args, cwd=str(ROOT), stdout=asyncio.subprocess.PIPE, stderr=log,
        stdin=asyncio.subprocess.PIPE if stdin else None,
        env={**os.environ, "PYTHONPATH": f"{ROOT / 'src'}{os.pathsep}{ROOT}", **(env or {})},
    )  # fmt: skip


async def drain(proc: asyncio.subprocess.Process) -> None:
    """Keep reading a child's stdout so a full pipe never blocks it (a blocked fake looks like a slow service)."""
    assert proc.stdout is not None
    while await proc.stdout.readline():
        pass


async def read_value(proc: asyncio.subprocess.Process, key: str, timeout: float = 60) -> str:
    assert proc.stdout is not None
    while True:
        line = (await asyncio.wait_for(proc.stdout.readline(), timeout)).decode().strip()
        if not line:  # end of output: the process exited without printing it
            code = await proc.wait()
            raise RuntimeError(
                f"process exited with {code} before printing {key}; see loadtest/results/*.log"
            )
        if line.startswith(f"{key}="):
            return line.split("=", 1)[1]


async def main(
    seconds: float, users_n: int, approvers_n: int, delay: float, replicas: int = 1
) -> dict[str, object]:
    server = infra.pg_server()
    await infra.ensure_roles(server)
    run_id = infra.new_run_id()
    db = await infra.create_database(server, run_id)
    box = infra.valkey_sandbox(run_id)
    engine = create_async_engine(db.app_url, pool_size=10)
    fake = None
    services: list[asyncio.subprocess.Process] = []
    try:
        await infra.migrate(db.migrator_url)
        fake = await spawn("-m", "tests.fakes.fake_mcp_server", "--tool-delay", str(delay))
        fake_port = int(await read_value(fake, "PORT"))
        fake_drain = asyncio.create_task(drain(fake))
        bases: list[str] = []
        for _ in range(
            replicas
        ):  # replicas of the service: separate processes sharing Postgres and Valkey, like containers
            service = await spawn(
                "-m", "loadtest.service", stdin=True,
                env={"LT_DB_URL": db.app_url, "LT_VALKEY_URL": box.url, "LT_VALKEY_NS": box.namespace,
                     "LT_MCP_URL": f"http://127.0.0.1:{fake_port}/mcp"},
            )  # fmt: skip
            services.append(service)
            bases.append(f"http://127.0.0.1:{int(await read_value(service, 'PORT'))}")
        service_drains = [asyncio.create_task(drain(sv)) for sv in services]
        users = [uuid4() for _ in range(users_n)]
        writers = [uuid4() for _ in range(approvers_n)]
        for u in (*users, *writers):
            await seed_user(engine, u)
        clients = [
            httpx.AsyncClient(base_url=b, timeout=30, limits=httpx.Limits(max_connections=200))
            for b in bases
        ]
        try:
            everyone = [*users, *writers]
            await asyncio.gather(
                *(
                    clients[k % replicas].post(
                        "/internal/v1/tools/list", headers=LLM, json={"user_id": str(u)}
                    )
                    for k, u in enumerate(everyone)
                )
            )  # prime: later lists are cache hits
            lats: dict[str, list[float]] = {"list": [], "call": []}
            errors: list[str] = []
            deadline = time.monotonic() + seconds
            await asyncio.gather(
                *(
                    user_loop(clients[k % replicas], u, deadline, lats, errors)
                    for k, u in enumerate(users)
                )
            )
            search_calls = (await fake_stats(fake_port)).get("search", 0)
            before_writes = (await fake_stats(fake_port)).get("create_page", 0)
            approvals: list[float] = []
            plans: list[float] = []
            await asyncio.gather(
                *(
                    approver(clients[(users_n + i) % replicas], u, i, approvals, plans, errors)
                    for i, u in enumerate(writers)
                )
            )
            writes_run = (await fake_stats(fake_port)).get("create_page", 0) - before_writes
        finally:
            for c in clients:
                await c.aclose()
        dropped = 0
        for sv, d in zip(services, service_drains, strict=True):
            assert sv.stdin is not None
            sv.stdin.write(b"stop\n")
            await sv.stdin.drain()
            d.cancel()
            await asyncio.gather(d, return_exceptions=True)  # only one reader per stream
            dropped += int(await read_value(sv, "DROPPED"))
            await asyncio.wait_for(sv.wait(), 30)
        fake_drain.cancel()
        async with engine.connect() as c:
            rows = (
                await c.execute(
                    sa.text("SELECT count(*) FROM tool_calls WHERE user_id = ANY(:ids)"),
                    {"ids": [*users, *writers]},
                )
            ).scalar_one()
        expected_rows = (
            len(lats["call"]) + 2 * approvers_n
        )  # reads that called + (plan + approve) per approver
        return {
            "users": users_n, "replicas": replicas, "seconds": seconds, "tool_delay_ms": delay * 1000,
            "list_cache_hit": summary(lats["list"]), "call": summary(lats["call"]),
            "call_p95_minus_delay_ms": round(pct(lats["call"], 0.95) - delay * 1000, 1),
            "plan_write": summary(plans), "approve": summary(approvals),
            "errors": len(errors), "error_samples": errors[:5],
            "calls_made": len(lats["call"]), "fake_search_calls": search_calls,
            "writes_planned": approvers_n, "writes_run_at_the_app": writes_run,
            "audit_rows": rows, "audit_rows_expected": expected_rows, "audit_dropped": dropped,
        }  # fmt: skip
    finally:
        for proc in (*services, fake):
            if proc is not None and proc.returncode is None:
                proc.terminate()
                await proc.wait()
        await engine.dispose()
        await infra.clean_valkey(box)
        await infra.drop_database(db)


def show(r: dict[str, object]) -> None:
    print(json.dumps(r, indent=2))
    list_s, call_s = r["list_cache_hit"], r["call"]  # type: ignore[assignment]
    verdict = {
        "tools/list (cache hit) p95 < 30 ms": list_s["p95_ms"] < 30,  # type: ignore[index]
        f"tools/call p95 < 300 ms + {r['tool_delay_ms']:.0f} ms": call_s["p95_ms"]
        < 300 + float(r["tool_delay_ms"]),  # type: ignore[arg-type,index]
        "no errors": r["errors"] == 0,
        "every write ran exactly once": r["writes_run_at_the_app"] == r["writes_planned"],
        "no audit row dropped": r["audit_dropped"] == 0
        and r["audit_rows"] == r["audit_rows_expected"],
    }
    print()
    for name, ok in verdict.items():
        print(("PASS  " if ok else "FAIL  ") + name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--users", type=int, default=50)
    parser.add_argument("--approvers", type=int, default=10)
    parser.add_argument(
        "--replicas",
        type=int,
        default=1,
        help="service processes (like containers) sharing Postgres and Valkey",
    )
    parser.add_argument(
        "--delay", type=float, default=0.3, help="the fake app's tool time in seconds"
    )
    args = parser.parse_args()
    out = asyncio.run(main(args.seconds, args.users, args.approvers, args.delay, args.replicas))
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / f"replicas{args.replicas}.json").write_text(
        json.dumps(out, indent=2), encoding="utf-8"
    )
    show(out)
