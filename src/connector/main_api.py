"""uvicorn entry point: `uvicorn connector.main_api:app`."""

from connector.api.app_factory import create_app
from connector.platform.observability import configure_logging, init_sentry
from connector.platform.settings import get_settings
from connector.platform.wiring import build_container

settings = get_settings()  # raises in production with any unsafe value
configure_logging()
init_sentry(settings.SENTRY_DSN, settings.ENV)
app = create_app(build_container(settings))
