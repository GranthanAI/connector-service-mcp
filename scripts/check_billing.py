"""One read-only GetEntitlements call to the running billing-service, to see whether it accepts our token.

    uv run python -m scripts.check_billing [--target 127.0.0.1:50061]

Prints the connectors limit, or the failure. Not a test: it talks to the real billing-service.
"""

import argparse
import asyncio
import sys
import uuid

from connector.platform.billing.grpc_client import BillingGrpcClient
from connector.platform.errors import BillingUnavailable
from connector.platform.settings import get_settings


async def main(target: str) -> int:
    settings = get_settings()
    client = BillingGrpcClient(target, settings.CONN_BILLING_TOKEN)
    try:
        limits = await client.limits_for(uuid.uuid4())
    except BillingUnavailable:
        print("billing refused or did not answer (check SERVICE_TOKEN_KEYS and CONN_BILLING_TOKEN)")
        return 1
    finally:
        await client.close()
    print(
        f"billing answered: connectors={limits.connectors} connector_writes_per_day={limits.connector_writes_per_day}"
    )
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--target", default=None)
    args = parser.parse_args()
    sys.exit(asyncio.run(main(args.target or get_settings().BILLING_GRPC_TARGET)))
