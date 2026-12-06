"""GET /connectors/v1/oauth/callback: where the app sends the browser back. Public (no gateway secret): it trusts
only its one-time `state`. Always answers 302 to the frontend with `?connected=<app>` or `?error=<code>`; nothing
else (no code, state, token or error description) is ever put in the redirect."""

from urllib.parse import quote

import structlog
from fastapi import APIRouter, Request
from fastapi.responses import RedirectResponse

from connector.api.deps import ContainerDep
from connector.platform.context import current_context
from connector.platform.errors import HIDDEN_FROM_CALLERS, ConnectorError

router = APIRouter(tags=["oauth"])
log = structlog.get_logger("connector.callback")
HEADERS = {"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"}


def _redirect(base: str, path: str, query: str) -> RedirectResponse:
    return RedirectResponse(f"{base.rstrip('/')}{path}?{query}", status_code=302, headers=HEADERS)


@router.get("/oauth/callback", include_in_schema=False)
async def oauth_callback(
    request: Request,
    container: ContainerDep,
    state: str | None = None,
    code: str | None = None,
    error: str | None = None,
) -> RedirectResponse:
    frontend = container.settings.FRONTEND_URL
    ctx = current_context()
    assert ctx is not None
    try:
        result = await container.complete_connect(ctx, state, code, error)
    except ConnectorError as exc:
        shown = "INTERNAL" if isinstance(exc, HIDDEN_FROM_CALLERS) else exc.code
        log.info("oauth_callback_failed", code=shown)
        return _redirect(frontend, "/settings/connectors", f"error={quote(shown)}")
    except Exception as exc:
        log.exception("oauth_callback_crashed", error=type(exc).__name__)
        return _redirect(frontend, "/settings/connectors", "error=INTERNAL")
    return _redirect(frontend, result.return_to, f"connected={quote(result.app_id)}")
