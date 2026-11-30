"""ListApps (LLD 7.2): every catalogue app with the user's connection status, plus the plan's connection count."""

from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID

from connector.app.plan_gate import PlanGate
from connector.app.ports import UnitOfWork
from connector.domain.catalog import Catalog
from connector.domain.connection import ConnStatus


@dataclass(frozen=True)
class AppView:
    app_id: str
    name: str
    enabled: bool
    status: str  # not_connected | active | needs_reauth
    connection_id: UUID | None = None
    account_label: str | None = None


@dataclass(frozen=True)
class AppsView:
    catalog_version: str
    connections_used: int
    connections_allowed: int | None  # None = unlimited
    apps: list[AppView]


class ListApps:
    def __init__(
        self, catalog: Catalog, uow_factory: Callable[[], UnitOfWork], plan_gate: PlanGate
    ) -> None:
        self._catalog = catalog
        self._uow_factory = uow_factory
        self._plan_gate = plan_gate

    async def __call__(self, user_id: UUID) -> AppsView:
        async with self._uow_factory() as uow:
            live = await uow.connections.list_for_user(user_id, live_only=True)
        limits = await self._plan_gate.for_listing(user_id)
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
                    enabled=spec.enabled,
                    status=status,
                    connection_id=conn.id if conn else None,
                    account_label=conn.account_label if conn else None,
                )
            )
        allowed = None if limits.connectors < 0 else limits.connectors
        return AppsView(self._catalog.version, len(live), allowed, apps)
