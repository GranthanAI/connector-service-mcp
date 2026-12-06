"""Logging (structlog JSON with correlation_id), Sentry, and every Prometheus metric from LLD section 15.

Later phases only import and use the metrics defined here. Metrics are shared across uvicorn workers through
PROMETHEUS_MULTIPROC_DIR when it is set.
"""

import logging
import os

# A read-only container mounts a fresh tmpfs on /tmp, so the multiprocess metrics directory does not exist yet: make it before
# prometheus_client (imported below) opens its first metric file. (The API's CMD also does this; the worker has no such step.)
if _metrics_dir := os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
    os.makedirs(_metrics_dir, exist_ok=True)

import sentry_sdk
import structlog
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
)

from connector.platform.redaction import sentry_before_send, structlog_processor


def init_sentry(dsn: str, environment: str) -> bool:
    """Send errors to Sentry with secrets stripped. A no-op without a DSN."""
    if not dsn:
        return False
    sentry_sdk.init(  # type: ignore[call-arg,unused-ignore]
        dsn=dsn,
        environment=environment,
        send_default_pii=False,
        before_send=sentry_before_send,  # type: ignore[arg-type,unused-ignore]
    )
    return True


def configure_logging() -> None:
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,  # correlation_id, trace_id, user_id ... bound per request
            structlog.processors.add_log_level,
            structlog_processor,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        cache_logger_on_first_use=True,
    )
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(
        logging.WARNING
    )  # its INFO lines carry full URLs, including query strings
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    for noisy in (
        "httpx2",
        "httpcore2",
        "mcp",
    ):  # the MCP SDK and its HTTP client log URLs and session ids at INFO
        logging.getLogger(noisy).setLevel(logging.WARNING)


def metrics_payload() -> tuple[bytes, str]:
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)  # type: ignore[no-untyped-call]
        return generate_latest(registry), CONTENT_TYPE_LATEST
    return generate_latest(), CONTENT_TYPE_LATEST


_SECONDS = (0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 12.0, 15.0)

TOOL_CALLS = Counter("connector_tool_calls_total", "Tool calls", ["app", "tool", "status"])
TOOL_CALL_SECONDS = Histogram(
    "connector_tool_call_seconds", "Tool call latency", ["app"], buckets=_SECONDS
)
TOOLS_LIST_SECONDS = Histogram(
    "connector_tools_list_seconds",
    "tools/list latency",
    ["cache"],  # hit | miss
    buckets=(0.001, 0.005, 0.01, 0.03, 0.1, 0.25, 0.5, 1.0, 2.0, 4.0),
)
OAUTH_TOTAL = Counter("connector_oauth_total", "OAuth sign-in outcomes", ["app", "result"])
REFRESH_TOTAL = Counter("connector_refresh_total", "Token refresh outcomes", ["app", "result"])
BREAKER_STATE = Gauge(
    "connector_breaker_state",
    "Circuit breaker: 0 closed, 1 half-open, 2 open",
    ["app"],
    multiprocess_mode="livemax",
)
BULKHEAD_REJECTED = Counter(
    "connector_bulkhead_rejected_total",
    "Calls refused because an app was at its concurrency cap",
    ["app"],
)
RATE_LIMITED = Counter("connector_rate_limited_total", "Calls refused by a rate limit", ["bucket"])
AUDIT_DROPPED = Counter(
    "connector_audit_dropped_total", "Audit rows dropped because the queue was full"
)
DECRYPT_FAILURES = Counter(
    "connector_decrypt_failures_total", "Stored secrets that failed to decrypt"
)
CONNECTIONS = Gauge(
    "connector_connections",
    "Connections by app and status (refreshed every 5 min by the worker)",
    ["app", "status"],
    multiprocess_mode="livemax",
)
OUTBOX_LAG_SECONDS = Gauge(
    "outbox_lag_seconds", "Age of the oldest unpublished outbox row", multiprocess_mode="livemax"
)
CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Messages behind on a consumed topic (end offset minus committed offset)",
    ["topic", "partition", "group"],
    multiprocess_mode="livemax",
)

STUCK_ACTIONS = Counter(
    "connector_stuck_actions_total",
    "Approved actions whose process died, found by the stuck_actions job",
    ["outcome"],  # not_run (never sent) | outcome_unknown (may have been sent)
)
DLQ_MESSAGES = Counter(
    "connector_dlq_messages_total", "Consumed messages parked in connector.dlq", ["topic"]
)
CONSUMER_ERRORS = Counter(
    "connector_consumer_errors_total", "Errors in a Kafka consumer loop", ["topic", "error"]
)

VALKEY_ERRORS = Counter(
    "connector_valkey_errors_total",
    "Valkey calls that failed; limits fail open and caches are skipped (alert on a sustained rate)",
    ["component"],
)

OAUTH_CLIENT_BROKEN = Counter(
    "connector_oauth_client_broken_total",
    "OAuth clients an app no longer accepts (invalid_client); every grant made under one needs a new sign-in",
    ["app"],
)
