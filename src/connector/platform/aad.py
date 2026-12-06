"""Associated-data builders for encryption (LLD 6.2). A ciphertext copied into another row or field fails to
decrypt, because the AAD names the row, the user and the field."""

from uuid import UUID

FIELDS = frozenset({"access", "refresh"})


def aad_credentials(conn_id: UUID, user_id: UUID, field: str) -> bytes:
    if field not in FIELDS:
        raise ValueError("field must be 'access' or 'refresh'")
    return f"credentials:{conn_id}:{user_id}:{field}".encode()


def aad_oauth_client(app_id: str, client_id: str = "") -> bytes:
    """A client secret is bound to its app and, once there can be several clients per app, to its client id."""
    return (
        f"oauth_client:{app_id}:{client_id}".encode()
        if client_id
        else f"oauth_client:{app_id}".encode()
    )


def aad_action_args(action_id: UUID, user_id: UUID) -> bytes:
    return f"action_args:{action_id}:{user_id}".encode()


def aad_action_result(action_id: UUID, user_id: UUID) -> bytes:
    return f"action_result:{action_id}:{user_id}".encode()


def aad_job_payload(job_kind: str, dedupe_key: str) -> bytes:
    """Sealed job payloads (revoke jobs) are bound to the job that carries them."""
    return f"job:{job_kind}:{dedupe_key}".encode()


def aad_idempotency(scope: str, key: str) -> bytes:
    """Sealed idempotent responses (OAuth start routes) are bound to the user, route and key they belong to."""
    return f"idempotency:{scope}:{key}".encode()
