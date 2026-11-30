"""Every error the service can return, with a unique code and HTTP status (LLD 4.8)."""

from typing import Any, ClassVar


class ConnectorError(Exception):
    code: ClassVar[str] = "INTERNAL"
    http_status: ClassVar[int] = 500
    retryable: ClassVar[bool] = False

    def __init__(self, detail: str = "", **extra: Any) -> None:
        super().__init__(detail)
        self.detail = detail
        self.extra = extra

    def __repr__(self) -> str:
        # Extras can carry values the caller should not log; show only the code.
        return f"{type(self).__name__}(code={self.code})"


class AppNotSupported(ConnectorError):
    code = "APP_NOT_SUPPORTED"
    http_status = 404


class ConnectorLimit(ConnectorError):
    code = "CONNECTOR_LIMIT"
    http_status = 403


class AlreadyConnected(ConnectorError):
    code = "ALREADY_CONNECTED"
    http_status = 409


class OAuthStateInvalid(ConnectorError):
    code = "OAUTH_STATE_INVALID"
    http_status = 400


class OAuthDenied(ConnectorError):
    code = "OAUTH_DENIED"
    http_status = 400


class OAuthExchangeFailed(ConnectorError):
    code = "OAUTH_EXCHANGE_FAILED"
    http_status = 502


class NotConnected(ConnectorError):
    code = "NOT_CONNECTED"
    http_status = 404


class NeedsReauth(ConnectorError):
    code = "NEEDS_REAUTH"
    http_status = 409


class ToolNotAllowed(ConnectorError):
    code = "TOOL_NOT_ALLOWED"
    http_status = 403


class InvalidArgs(ConnectorError):
    code = "INVALID_ARGS"
    http_status = 422


class ToolFailed(ConnectorError):
    code = "TOOL_ERROR"  # MCP isError=true
    http_status = 422


class WriteNotInPlan(ConnectorError):
    code = "WRITE_NOT_IN_PLAN"
    http_status = 403


class RateLimited(ConnectorError):
    code = "RATE_LIMITED"
    http_status = 429
    retryable = True


class AppRateLimited(ConnectorError):
    code = "APP_RATE_LIMITED"
    http_status = 429
    retryable = True


class AppUnavailable(ConnectorError):
    code = "APP_UNAVAILABLE"
    http_status = 502
    retryable = True


class CallTimeout(ConnectorError):
    code = "TIMEOUT"
    http_status = 504
    retryable = True


class ActionExpired(ConnectorError):
    code = "ACTION_EXPIRED"
    http_status = 410


class ActionNotPending(ConnectorError):
    code = "ACTION_NOT_PENDING"
    http_status = 409


class AppMisconfigured(ConnectorError):
    code = "APP_MISCONFIGURED"
    http_status = 500


# Not in the LLD's list but implied by its rules (4.2, 4.5); kept apart from the public codes.
class InvalidTransition(ConnectorError):
    code = "INVALID_TRANSITION"
    http_status = 409


class ToolSchemaTooLarge(ConnectorError):
    code = "TOOL_SCHEMA_TOO_LARGE"
    http_status = 500


class CatalogError(ConnectorError):
    code = "CATALOG_INVALID"
    http_status = 500

    def __init__(self, problems: list[str] | str = "", **extra: Any) -> None:
        self.problems = [problems] if isinstance(problems, str) and problems else list(problems)
        super().__init__("; ".join(self.problems), **extra)


def all_error_classes() -> list[type[ConnectorError]]:
    found: list[type[ConnectorError]] = []
    stack = list(ConnectorError.__subclasses__())
    while stack:
        cls = stack.pop()
        found.append(cls)
        stack.extend(cls.__subclasses__())
    return found


class DecryptError(ConnectorError):
    """A sealed value could not be opened. The message never says why (wrong key, AAD or tampered blob)."""

    code = "DECRYPT_FAILED"
    http_status = 500


class BillingUnavailable(ConnectorError):
    code = "BILLING_UNAVAILABLE"
    http_status = 502
    retryable = True
