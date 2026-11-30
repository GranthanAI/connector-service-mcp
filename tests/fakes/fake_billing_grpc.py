"""An in-process grpc.aio BillingInternal server on 127.0.0.1:<random port>. The test sets what GetEntitlements answers,
how slow it is, how many calls fail with UNAVAILABLE first, and which bearer token it requires. Never calls billing."""

import asyncio
from dataclasses import dataclass, field

import grpc

from connector.gen.granthan.billing.v1 import billing_pb2, billing_pb2_grpc


@dataclass
class Call:
    user_id: str
    authorization: str
    correlation_id: str | None


@dataclass
class FakeBilling(billing_pb2_grpc.BillingInternalServicer):  # type: ignore[misc]
    limits: dict[str, int] = field(
        default_factory=lambda: {"connectors": 5, "connector_writes_per_day": 20}
    )
    required_token: str | None = "dev-billing-token"
    latency_s: float = 0.0
    unavailable_first: int = 0  # the first N calls answer UNAVAILABLE
    fail_code: grpc.StatusCode | None = None  # every call answers this status
    calls: list[Call] = field(default_factory=list)
    port: int = 0
    _server: grpc.aio.Server | None = None

    async def GetEntitlements(  # noqa: N802
        self, request: billing_pb2.GetEntitlementsRequest, context: grpc.aio.ServicerContext
    ) -> billing_pb2.Entitlements:
        meta = {k: v for k, v in context.invocation_metadata()}
        self.calls.append(
            Call(request.user_id, str(meta.get("authorization", "")), meta.get("x-correlation-id"))
        )  # type: ignore[arg-type]
        if self.latency_s:
            await asyncio.sleep(self.latency_s)
        if self.unavailable_first > 0:
            self.unavailable_first -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "fake outage")
        if self.fail_code is not None:
            await context.abort(self.fail_code, "fake failure")
        if (
            self.required_token is not None
            and meta.get("authorization") != f"Bearer {self.required_token}"
        ):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "bad token")
        return billing_pb2.Entitlements(
            user_id=request.user_id, plan_code="fake", limits=self.limits
        )

    async def start(self) -> str:
        server = grpc.aio.server()
        billing_pb2_grpc.add_BillingInternalServicer_to_server(self, server)  # type: ignore[no-untyped-call]
        self.port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        self._server = server
        return f"127.0.0.1:{self.port}"

    async def stop(self) -> None:
        if self._server is not None:
            await self._server.stop(None)
            self._server = None
