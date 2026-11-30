"""Worker entry point: `python -m connector.main_worker`. Phase 0: starts, logs, waits for a signal, exits 0."""

import asyncio
import signal

import structlog

from connector.observability import configure_logging
from connector.settings import get_settings


async def run() -> int:
    get_settings()  # fail fast on an unsafe production configuration
    configure_logging()
    log = structlog.get_logger("connector.worker")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows event loops have no add_signal_handler
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    log.info("worker started, nothing to run until Phase 3")
    await stop.wait()
    log.info("worker stopping")
    return 0


def main() -> None:
    raise SystemExit(asyncio.run(run()))


if __name__ == "__main__":
    main()
