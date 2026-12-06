"""Re-encrypt every sealed value that is not on the current key, now (the same work as the daily `rekey` job).

    uv run python -m scripts.rekey

Run it after adding a new key at the FRONT of CONNECTOR_ENCRYPTION_KEYS (keep the old one after it) everywhere.
It prints how many rows it moved and how many it could not read. Remove the old key only when a run reports
`moved 0` and `left 0`. Prints counts only, never a value.
"""

import asyncio
import sys

from connector.platform.settings import get_settings
from connector.platform.wiring import build_container


async def run() -> int:
    container = build_container(get_settings())
    try:
        report = await container.job_deps.rekey()  # type: ignore[misc]
        print(
            f"current key: {container.cipher.current_key_id()}\n"
            f"moved {report.moved}: credentials {report.credentials}, oauth clients {report.oauth_clients}, "
            f"job payloads {report.jobs}, idempotency responses {report.idempotency}\n"
            f"left {report.left} (unreadable rows; check the logs)"
        )
        return 1 if report.left else 0
    finally:
        await container.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(run()))
