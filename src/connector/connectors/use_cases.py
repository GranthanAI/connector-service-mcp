"""ListApps (LLD 7.2): every catalogue app with the user's connection status, plus the plan's connection count."""

from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID

from connector.connections.domain import ConnStatus
from connector.connections.use_cases.deleted_users import DeletedUsers
from connector.connectors.domain import Catalog, revokes_at_app
from connector.platform.plan_gate import PlanGate
from connector.platform.ports import OAuthClientResolver, UnitOfWork
from connector.platform.records import ConnectionRecord


@dataclass(frozen=True)
class AppView:
    app_id: str
    name: str
    enabled: bool
    status: str  # not_connected | active | needs_reauth
    connection_id: UUID | None = None
    account_label: str | None = None
    revoke_at_app: bool = True
    description: str = ""
    icon: str = ""
    manage_url: str | None = None


@dataclass(frozen=True)
class AppsView:
    catalog_version: str
    connections_used: int
    connections_allowed: int | None  # None = unlimited, or unknown when limits_known is False
    limits_known: bool
    apps: list[AppView]


class ListApps:
    def __init__(
        self,
        catalog: Catalog,
        uow_factory: Callable[[], UnitOfWork],
        plan_gate: PlanGate,
        clients: OAuthClientResolver,
        deleted_users: DeletedUsers,
    ) -> None:
        self._deleted_users = deleted_users
        self._clients = clients
        self._catalog = catalog
        self._uow_factory = uow_factory
        self._plan_gate = plan_gate

    async def __call__(self, user_id: UUID) -> AppsView:
        live: list[ConnectionRecord] = []
        if not await self._deleted_users.is_deleted(
            user_id
        ):  # a deleted account sees nothing connected
            async with self._uow_factory() as uow:
                live = await uow.connections.list_for_user(user_id, live_only=True)
        limits, known = await self._plan_gate.listing(user_id)
        by_app = {c.app_id: c for c in live}
        apps = []
        for spec in self._catalog.apps.values():
            conn = by_app.get(spec.app_id)
            status = (
                "not_connected"
                if conn is None
                else ("needs_reauth" if conn.status is ConnStatus.NEEDS_REAUTH else "active")
            )
            apps.append(
                AppView(
                    app_id=spec.app_id,
                    name=spec.name,
                    enabled=spec.enabled and self._clients.is_configured(spec),
                    status=status,
                    connection_id=conn.id if conn else None,
                    account_label=conn.account_label if conn else None,
                    revoke_at_app=revokes_at_app(spec),
                    description=spec.description,
                    icon=spec.icon,
                    manage_url=spec.manage_url,
                )
            )
        allowed = limits.connectors if known and limits.connectors >= 0 else None
        return AppsView(self._catalog.version, len(live), allowed, known, apps)
