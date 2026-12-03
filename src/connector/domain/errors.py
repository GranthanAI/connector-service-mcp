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


class AccountDeleted(ConnectorError):
    code = (
        "USER_DELETED"  # the account was deleted; auth-service may still honour an old access token
    )
    http_status = 403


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


class ActionNotFound(ConnectorError):
    code = "ACTION_NOT_FOUND"  # unknown, or another user's: the same answer for both
    http_status = 404


class ActionAlreadyPending(ConnectorError):
    """A second write was planned for the same message. `extra["action_id"]` is the first one's id."""

    code = "ACTION_ALREADY_PENDING"
    http_status = 409


class ActionStale(ConnectorError):
    """The app's tool no longer accepts the arguments the user approved (its schema changed meanwhile)."""

    code = "ACTION_STALE"
    http_status = 409


class OutcomeUnknown(ConnectorError):
    """A write was sent and the answer was lost (timeout or dropped connection): it may have happened at the app."""

    code = "OUTCOME_UNKNOWN"
    http_status = 502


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


class WriteLimitReached(ConnectorError):
    """The user's daily write limit is used up. Used from Phase 9; the day is the IST calendar day."""

    code = "WRITE_LIMIT_REACHED"
    http_status = 429
    retryable = True


# --- request-level errors, raised by middleware and the idempotency layer ---
class Unauthenticated(ConnectorError):
    code = "UNAUTHENTICATED"
    http_status = 401


class ForbiddenCaller(ConnectorError):
    code = "FORBIDDEN_CALLER"
    http_status = 403


class RequestTooLarge(ConnectorError):
    code = "REQUEST_TOO_LARGE"
    http_status = 413


class InvalidRequest(ConnectorError):
    code = "INVALID_REQUEST"
    http_status = 422


class IdempotencyMismatch(ConnectorError):
    code = "IDEMPOTENCY_MISMATCH"
    http_status = 422


class IdempotencyInProgress(ConnectorError):
    code = "IDEMPOTENCY_IN_PROGRESS"
    http_status = 409
    retryable = True


class IdempotencyKeyRequired(ConnectorError):
    code = "IDEMPOTENCY_KEY_REQUIRED"
    http_status = 400


class Internal(ConnectorError):
    code = "INTERNAL"
    http_status = 500


# Errors whose detail must never reach a caller: they render as 500 INTERNAL (logs and metrics carry the detail).
HIDDEN_FROM_CALLERS: tuple[type[ConnectorError], ...] = (
    DecryptError,
    CatalogError,
    ToolSchemaTooLarge,
)


class RefreshRejected(ConnectorError):
    """The app refused a refresh token for good (`invalid_grant`): the user has to sign in again. Never retried."""

    code = "REFRESH_REJECTED"
    http_status = 409


class ClientRejected(ConnectorError):
    """The app does not recognise our OAuth client (`invalid_client`): the registration is unusable."""

    code = "CLIENT_REJECTED"
    http_status = 502


class AppAuthError(ConnectorError):
    """The app answered 401 to our access token. Internal: CallTool forces one refresh and retries, then needs_reauth."""

    code = "APP_AUTH_ERROR"
    http_status = 401
