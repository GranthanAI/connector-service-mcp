"""Worker entry point: `python -m connector.main_worker`.

Runs the outbox relay, the job runner and the scheduler until SIGTERM or SIGINT, then stops them (within 20 s) and
closes the container. The API process does not start any of these.
"""

import asyncio
import signal
from datetime import timedelta

import structlog

from connector.jobs.gauge import ConnectionGauge
from connector.jobs.handlers import MAX_ATTEMPTS, load_all
from connector.jobs.runner import JobRunner
from connector.jobs.scheduler import Recurring, Scheduler
from connector.jobs.worker_health import (
    HealthServer,
    LagReporter,
    WorkerHealth,
    create_health_app,
)
from connector.platform.kafka.user_consumer import make_user_consumer
from connector.platform.observability import configure_logging, init_sentry
from connector.platform.settings import get_settings
from connector.platform.wiring import build_container

STOP_TIMEOUT_S = 20.0


async def run() -> int:
    settings = get_settings()  # fail fast on an unsafe production configuration
    configure_logging()
    init_sentry(settings.SENTRY_DSN, settings.ENV)
    log = structlog.get_logger("connector.worker")
    container = build_container(settings)

    from connector.platform.kafka.outbox_relay import OutboxRelay

    relay = OutboxRelay(container.uow_factory, container.producer, container.clock)
    runner = JobRunner(
        container.uow_factory,
        container.clock,
        container.cipher,
        load_all(),
        deps=container.job_deps,
    )
    scheduler = Scheduler(
        container.uow_factory,
        container.clock,
        [
            Recurring("proactive_refresh", every=timedelta(minutes=5)),
            Recurring("partitions", daily_at="02:10 IST"),
            Recurring("purge_sweep", daily_at="02:30 IST"),
            Recurring("rekey", daily_at="03:00 IST"),
            Recurring("idempotency_gc", every=timedelta(hours=1)),
            Recurring("table_counts", every=timedelta(days=7)),
            Recurring("expire_actions", every=timedelta(minutes=1)),
            Recurring("stuck_actions", every=timedelta(minutes=1)),
        ],
        max_attempts=lambda kind: MAX_ATTEMPTS.get(kind, 10),
    )

    gauge = ConnectionGauge(container.uow_factory, list(container.catalog.apps))
    user_consumer = make_user_consumer(
        container.purge_user,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        producer=container.producer,
        group_id=settings.KAFKA_USER_CONSUMER_GROUP,
        topic=settings.KAFKA_USER_DELETED_TOPIC,
        dlq_topic=settings.KAFKA_DLQ_TOPIC,
    )

    health = WorkerHealth(
        container.probes["postgres"],
        relay,
        [user_consumer],
        probe_timeout_s=settings.READY_PROBE_TIMEOUT_SECONDS,
    )
    health_server = HealthServer(
        create_health_app(health), settings.WORKER_HEALTH_HOST, settings.WORKER_HEALTH_PORT
    )
    lag = LagReporter([user_consumer])

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    stop_signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(
        signal, "SIGBREAK"
    ):  # Windows: Ctrl+Break, and CTRL_BREAK_EVENT sent to a process group
        stop_signals.append(signal.SIGBREAK)
    for sig in stop_signals:
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows event loops have no add_signal_handler
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))

    tasks = [
        asyncio.create_task(relay.run(stop), name="outbox-relay"),
        asyncio.create_task(runner.run(stop), name="job-runner"),
        asyncio.create_task(scheduler.run(stop), name="scheduler"),
        asyncio.create_task(gauge.run(stop), name="connections-gauge"),
        asyncio.create_task(user_consumer.run(stop), name="user-consumer"),
        asyncio.create_task(health_server.run(stop), name="health-server"),
        asyncio.create_task(lag.run(stop), name="consumer-lag"),
    ]
    log.info("worker started", components=[t.get_name() for t in tasks])
    await stop.wait()
    log.info("worker stopping")
    done, pending = await asyncio.wait(tasks, timeout=STOP_TIMEOUT_S)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    await container.close()
    log.info("worker stopped", forced=len(pending))
    return 0


def main() -> None:
    raise SystemExit(asyncio.run(run()))


if __name__ == "__main__":
    main()
