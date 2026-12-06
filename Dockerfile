# --- Build stage ---
FROM python:3.12-slim AS builder
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN pip install --no-cache-dir uv \
    && UV_PROJECT_ENVIRONMENT=/opt/venv uv sync --frozen --no-dev --no-install-project

# --- Runtime stage ---
FROM python:3.12-slim AS runner
WORKDIR /app
RUN useradd --system --uid 10001 --no-create-home app
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONPATH=/app/src
COPY src/ ./src/
COPY connectors/ ./connectors/
COPY migrations/ ./migrations/
COPY scripts/ ./scripts/
COPY alembic.ini ./
USER app
EXPOSE 8011
# One image, two processes: the API (default CMD) and the worker (`python -m connector.main_worker`).
# FORWARDED_ALLOW_IPS: proxies whose X-Forwarded-* headers are trusted (the gateway / load balancer).
# WEB_CONCURRENCY: uvicorn processes per container; /metrics is shared through PROMETHEUS_MULTIPROC_DIR.
ENV PROMETHEUS_MULTIPROC_DIR=/tmp/prometheus
RUN mkdir -p /tmp/prometheus && chown app /tmp/prometheus
CMD ["sh", "-c", "mkdir -p $PROMETHEUS_MULTIPROC_DIR && find $PROMETHEUS_MULTIPROC_DIR -name '*.db' -delete && exec uvicorn connector.main_api:app --host 0.0.0.0 --port 8011 --workers ${WEB_CONCURRENCY:-2} --proxy-headers --forwarded-allow-ips ${FORWARDED_ALLOW_IPS:-127.0.0.1}"]
