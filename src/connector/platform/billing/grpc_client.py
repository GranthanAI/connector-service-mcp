"""EntitlementsPort over billing-service's gRPC BillingInternal.GetEntitlements (LLD 6.7).

One grpc.aio channel per process. Metadata: `authorization: Bearer <CONN_BILLING_TOKEN>` and `x-correlation-id`.
Deadline 1 s, one retry on UNAVAILABLE. A missing limit key means billing's plans.yaml is older: the user is treated
as Free (1 connector, 0 writes) and a warning is logged once per process.
"""

from collections.abc import Mapping
from pathlib import Path
from typing import Any
from uuid import UUID

import grpc
import structlog

from connector.gen.granthan.billing.v1 import billing_pb2, billing_pb2_grpc
from connector.platform.context import current_correlation_id
from connector.platform.errors import BillingUnavailable
from connector.platform.limits import PlanLimits

log = structlog.get_logger("connector.billing")
FREE = PlanLimits(connectors=1, connector_writes_per_day=0)
DEADLINE_S = 1.0
_warned_missing = False


class BillingGrpcClient:
    def __init__(
        self,
        target: str,
        token: str,
        *,
        deadline_s: float = DEADLINE_S,
        tls: bool = False,
        ca_file: str | None = None,
    ) -> None:
        self._target = target
        self._tls = tls  # BILLING_GRPC_TLS: plain text on a private network by default; TLS when services span hosts
        self._ca_file = (
            ca_file  # the CA that signed billing's certificate (empty: the system roots)
        )
        self._channel: grpc.aio.Channel | None = None
        self._stub: Any = None  # the generated stub's own typing does not cover aio calls
        self._token = token
        self._deadline = deadline_s

    def _stub_in_this_loop(self) -> Any:
        """The channel is made on first use, inside the serving event loop. uvicorn imports the app (and so builds
        this client) before its loop exists, and a grpc.aio channel is tied to the loop it was created in."""
        if self._stub is None:
            if self._tls:
                roots = Path(self._ca_file).read_bytes() if self._ca_file else None
                self._channel = grpc.aio.secure_channel(
                    self._target, grpc.ssl_channel_credentials(root_certificates=roots)
                )
            else:
                self._channel = grpc.aio.insecure_channel(self._target)
            self._stub = billing_pb2_grpc.BillingInternalStub(self._channel)
        return self._stub

    async def close(self) -> None:
        if self._channel is not None:
            await self._channel.close(None)
            self._channel, self._stub = None, None

    async def limits_for(self, user_id: UUID) -> PlanLimits:
        metadata: list[tuple[str, str | bytes]] = [("authorization", f"Bearer {self._token}")]
        if cid := current_correlation_id():
            metadata.append(("x-correlation-id", cid))
        request = billing_pb2.GetEntitlementsRequest(user_id=str(user_id))
        code = "UNKNOWN"
        for _attempt in range(2):  # one retry, on UNAVAILABLE only
            try:
                response = await self._stub_in_this_loop().GetEntitlements(
                    request, timeout=self._deadline, metadata=tuple(metadata)
                )
                return _limits(response.limits)
            except grpc.aio.AioRpcError as exc:
                code = exc.code().name
                if exc.code() is not grpc.StatusCode.UNAVAILABLE:
                    break
        log.warning("billing_call_failed", grpc_code=code)
        raise BillingUnavailable("billing-service did not answer")


def _limits(limits: Mapping[str, int]) -> PlanLimits:
    global _warned_missing
    values = dict(limits)
    connectors = values.get("connectors")
    writes = values.get("connector_writes_per_day")
    if (connectors is None or writes is None) and not _warned_missing:
        _warned_missing = True
        log.warning("billing_limit_keys_missing", treated_as="free")
    return PlanLimits(
        connectors=FREE.connectors if connectors is None else int(connectors),
        connector_writes_per_day=FREE.connector_writes_per_day if writes is None else int(writes),
    )


def reset_missing_key_warning() -> None:
    """For tests: the warning is once per process."""
    global _warned_missing
    _warned_missing = False
