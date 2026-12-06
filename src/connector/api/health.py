"""GET /healthz (process is up), GET /readyz (dependencies), GET /metrics."""

import asyncio
from collections.abc import Mapping

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from connector.platform.observability import metrics_payload
from connector.platform.ports import Probe

REQUIRED = frozenset({"postgres"})  # only Postgres down makes the service not ready

router = APIRouter()


async def run_probe(probe: Probe, timeout: float) -> str:
    try:
        await asyncio.wait_for(probe(), timeout=timeout)
    except TimeoutError:
        return "timeout"
    except Exception:
        return "error"  # never put the exception text in the response: it can carry hostnames
    return "ok"


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request) -> Response:
    container = request.app.state.container
    probes: Mapping[str, Probe] = container.probes
    timeout = container.settings.READY_PROBE_TIMEOUT_SECONDS
    names = list(probes)
    results = await asyncio.gather(*(run_probe(probes[n], timeout) for n in names))
    details = dict(zip(names, results, strict=True))
    if any(details[n] != "ok" for n in names if n in REQUIRED):
        return JSONResponse({"status": "not_ready", "details": details}, status_code=503)
    degraded = any(v != "ok" for v in details.values())
    return JSONResponse({"status": "degraded" if degraded else "ok", "details": details})


@router.get("/metrics")
async def metrics() -> Response:
    body, content_type = metrics_payload()
    return Response(content=body, media_type=content_type)
