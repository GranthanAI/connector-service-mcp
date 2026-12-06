"""ReencryptOldKeys: move every sealed value to the current key (LLD 11 `rekey`, runbook "rotate encryption keys").

Covers `credentials`, `oauth_clients` secrets, sealed `jobs` payloads and sealed `idempotency_keys` responses, 500
rows per unit of work, each batch committed on its own. A row that cannot be read is counted in `left` and skipped
(a decrypt failure is also counted by the cipher); it never stops the others. `updated_at` of credentials is left
alone: the proactive refresh uses it as "last refreshed".
"""

import base64
from collections.abc import Callable
from dataclasses import dataclass, replace
from uuid import UUID

import structlog

from connector.platform.aad import (
    aad_action_args,
    aad_action_result,
    aad_credentials,
    aad_idempotency,
    aad_job_payload,
    aad_oauth_client,
)
from connector.platform.errors import DecryptError
from connector.platform.ports import SecretCipher, UnitOfWork
from connector.platform.records import CredentialRecord, Sealed

log = structlog.get_logger("connector.rekey")
BATCH = 500


@dataclass
class RekeyReport:
    credentials: int = 0
    oauth_clients: int = 0
    jobs: int = 0
    idempotency: int = 0
    actions: int = 0
    left: int = 0  # rows that could not be moved (unreadable); a rerun will not fix them

    @property
    def moved(self) -> int:
        return self.credentials + self.oauth_clients + self.jobs + self.idempotency + self.actions


class ReencryptOldKeys:
    def __init__(
        self, uow_factory: Callable[[], UnitOfWork], cipher: SecretCipher, batch: int = BATCH
    ) -> None:
        self._uow_factory = uow_factory
        self._cipher = cipher
        self._batch = batch

    async def __call__(self) -> RekeyReport:
        report = RekeyReport()
        current = self._cipher.current_key_id()
        await self._credentials(current, report)
        await self._clients(current, report)
        await self._jobs(current, report)
        await self._idempotency(current, report)
        await self._actions(current, report)
        log.info(
            "rekey_done",
            key=current,
            credentials=report.credentials,
            oauth_clients=report.oauth_clients,
            jobs=report.jobs,
            idempotency=report.idempotency,
            actions=report.actions,
            left=report.left,
        )
        return report

    def _reseal(self, sealed: Sealed, aad: bytes) -> Sealed:
        return self._cipher.encrypt(self._cipher.decrypt(sealed, aad), aad)

    async def _credentials(self, current: str, report: RekeyReport) -> None:
        after: UUID | None = None
        while True:
            async with self._uow_factory() as uow:
                rows = await uow.maintenance.credentials_not_key(current, after, self._batch)
                if not rows:
                    return
                for rec in rows:
                    after = rec.connection_id
                    conn = await uow.connections.get(rec.connection_id)
                    if conn is None:
                        report.left += 1
                        continue
                    try:
                        access = self._reseal(
                            rec.access_token, aad_credentials(conn.id, conn.user_id, "access")
                        )
                        refresh = (
                            self._reseal(
                                rec.refresh_token, aad_credentials(conn.id, conn.user_id, "refresh")
                            )
                            if rec.refresh_token
                            else None
                        )
                    except DecryptError:
                        report.left += 1
                        continue
                    await uow.credentials.upsert(
                        CredentialRecord(
                            rec.connection_id, access, refresh, rec.expires_at, rec.updated_at
                        )
                    )
                    report.credentials += 1
                await uow.commit()

    async def _clients(self, current: str, report: RekeyReport) -> None:
        after: tuple[str, str] | None = None
        while True:
            async with self._uow_factory() as uow:
                rows = await uow.maintenance.clients_not_key(current, after, self._batch)
                if not rows:
                    return
                for rec in rows:
                    after = (rec.app_id, rec.client_id)
                    if rec.client_secret is None:
                        continue
                    try:
                        sealed = self._reseal(
                            rec.client_secret, aad_oauth_client(rec.app_id, rec.client_id)
                        )
                    except DecryptError:
                        report.left += 1
                        continue
                    await uow.oauth_clients.upsert(replace(rec, client_secret=sealed))
                    report.oauth_clients += 1
                await uow.commit()

    async def _jobs(self, current: str, report: RekeyReport) -> None:
        after = 0
        while True:
            async with self._uow_factory() as uow:
                rows = await uow.maintenance.jobs_not_key(current, after, self._batch)
                if not rows:
                    return
                for job in rows:
                    after = job.id
                    if job.payload_sealed is None or job.dedupe_key is None:
                        continue
                    try:
                        sealed = self._reseal(
                            job.payload_sealed, aad_job_payload(job.kind, job.dedupe_key)
                        )
                    except DecryptError:
                        report.left += 1
                        continue
                    await uow.maintenance.replace_job_sealed(job.id, sealed)
                    report.jobs += 1
                await uow.commit()

    async def _actions(self, current: str, report: RekeyReport) -> None:
        after: UUID | None = None
        while True:
            async with self._uow_factory() as uow:
                rows = await uow.maintenance.actions_not_key(current, after, self._batch)
                if not rows:
                    return
                for rec in rows:
                    after = rec.id
                    try:
                        args = self._reseal(rec.args, aad_action_args(rec.id, rec.user_id))
                        result = (
                            self._reseal(rec.result, aad_action_result(rec.id, rec.user_id))
                            if rec.result
                            else None
                        )
                    except DecryptError:
                        report.left += 1
                        continue
                    await uow.maintenance.replace_action_sealed(rec.id, args, result)
                    report.actions += 1
                await uow.commit()

    async def _idempotency(self, current: str, report: RekeyReport) -> None:
        after: tuple[str, str] | None = None
        while True:
            async with self._uow_factory() as uow:
                rows = await uow.maintenance.idempotency_not_key(current, after, self._batch)
                if not rows:
                    return
                for scope, key, response in rows:
                    after = (scope, key)
                    try:
                        old = Sealed(
                            str(response["key_id"]),
                            base64.b64decode(str(response["sealed"]), validate=True),
                        )
                        new = self._reseal(old, aad_idempotency(scope, key))
                    except (DecryptError, KeyError, ValueError):
                        report.left += 1
                        continue
                    await uow.maintenance.replace_idempotency_response(
                        scope,
                        key,
                        {"sealed": base64.b64encode(new.blob).decode(), "key_id": new.key_id},
                    )
                    report.idempotency += 1
                await uow.commit()
