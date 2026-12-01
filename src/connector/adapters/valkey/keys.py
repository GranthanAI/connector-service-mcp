"""Every Valkey key, built in one place (LLD 9). A grep for the namespace string finds nothing else in src/.

Tests use a throwaway namespace such as `conn_test_1a2b3c4d:`.
"""

from datetime import date
from uuid import UUID

DEFAULT_NAMESPACE = "conn:"


class KeyBuilder:
    def __init__(self, namespace: str = DEFAULT_NAMESPACE) -> None:
        self.namespace = namespace

    def _k(self, *parts: object) -> str:
        return self.namespace + ":".join(str(p) for p in parts)

    def oauth_state(self, digest: str) -> str:
        return self._k("oauth", "state", digest)

    def oauth_meta(self, app_id: str) -> str:
        return self._k("oauth", "meta", app_id)

    def user_gen(self, user_id: UUID) -> str:
        return self._k("gen", user_id)

    def user_tools(self, user_id: UUID, generation: int) -> str:
        return self._k("tools", "user", user_id, generation)

    def remote_tools(self, conn_id: UUID, catalog_version: str) -> str:
        return self._k("tools", "remote", conn_id, catalog_version)

    def deleted_user(self, user_id: UUID) -> str:
        return self._k("deleted", user_id)

    def limits(self, user_id: UUID) -> str:
        return self._k("limits", user_id)

    def limits_last(self, user_id: UUID) -> str:
        return self._k("limits", "last", user_id)

    def refresh_lock(self, conn_id: UUID) -> str:
        return self._k("lock", "refresh", conn_id)

    def dcr_lock(self, app_id: str) -> str:
        return self._k("lock", "dcr", app_id)

    def rate(self, bucket: str, key: str) -> str:
        return self._k("rl", bucket, key)

    def semaphore(self, key: str) -> str:
        return self._k("sem", key)

    def user_calls(self, user_id: UUID) -> str:
        """The concurrency slots for one user's tool calls."""
        return self.semaphore(f"calls:{user_id}")

    def writes_today(self, user_id: UUID, day: date) -> str:
        return self._k("writes", user_id, day.strftime("%Y%m%d"))
