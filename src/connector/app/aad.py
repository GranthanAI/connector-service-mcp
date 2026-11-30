"""Associated-data builders for encryption (LLD 6.2). A ciphertext copied into another row or field fails to
decrypt, because the AAD names the row, the user and the field."""

from uuid import UUID

FIELDS = frozenset({"access", "refresh"})


def aad_credentials(conn_id: UUID, user_id: UUID, field: str) -> bytes:
    if field not in FIELDS:
        raise ValueError("field must be 'access' or 'refresh'")
    return f"credentials:{conn_id}:{user_id}:{field}".encode()


def aad_oauth_client(app_id: str) -> bytes:
    return f"oauth_client:{app_id}".encode()


def aad_action_args(action_id: UUID, user_id: UUID) -> bytes:
    return f"action_args:{action_id}:{user_id}".encode()


def aad_action_result(action_id: UUID, user_id: UUID) -> bytes:
    return f"action_result:{action_id}:{user_id}".encode()


def aad_job_payload(job_kind: str, dedupe_key: str) -> bytes:
    """Sealed job payloads (revoke jobs) are bound to the job that carries them."""
    return f"job:{job_kind}:{dedupe_key}".encode()
