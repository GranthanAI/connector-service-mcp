"""Metrics port over the Prometheus metrics defined in platform/observability.py."""

from connector.platform.observability import (
    OAUTH_CLIENT_BROKEN,
    OAUTH_TOTAL,
    REFRESH_TOTAL,
    TOOL_CALL_SECONDS,
    TOOL_CALLS,
    TOOLS_LIST_SECONDS,
)


class PrometheusMetrics:
    def tool_call(self, app: str, tool: str, status: str, seconds: float) -> None:
        TOOL_CALLS.labels(app, tool, status).inc()
        TOOL_CALL_SECONDS.labels(app).observe(seconds)

    def oauth(self, app: str, result: str) -> None:
        OAUTH_TOTAL.labels(app, result).inc()

    def refresh(self, app: str, result: str) -> None:
        REFRESH_TOTAL.labels(app, result).inc()

    def client_broken(self, app: str) -> None:
        OAUTH_CLIENT_BROKEN.labels(app).inc()

    def tools_list(self, cache: str, seconds: float) -> None:
        TOOLS_LIST_SECONDS.labels(cache).observe(seconds)
