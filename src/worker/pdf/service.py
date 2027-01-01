import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import UUID, uuid4

import httpx
from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.core.db.models import Export, File
from src.core.db.uow import UnitOfWork
from src.core.s3.keys import export_key
from src.core.storage import ObjectStorage
from src.worker.pdf.formatter import format_report_payload
from src.worker.pdf.renderer import render_pdf


class PdfService:
    def __init__(
        self,
        uow: UnitOfWork,
        storage: ObjectStorage,
        http: httpx.AsyncClient,
        tokens: AuthServiceTokenProvider,
    ) -> None:
        self.uow = uow
        self.storage = storage
        self.http = http
        self.tokens = tokens

    async def handle(self, message: MessageV1, *, last_attempt: bool = False) -> None:
        export_id = UUID(message.data["export_id"])
        file_id = None
        try:
            item = await self.uow.exports.get_export(export_id, lock=True)
            if item is not None and item.status == "rendering":
                item = await self._recover(item)
            if item is None or item.status in {"ready", "failed"}:
                await self.uow.rollback()
                return
            item.status = "rendering"
            kind, target_id, project_id, actor = (
                item.kind,
                item.target_id,
                item.project_id,
                item.requested_by,
            )
            if kind == "document":
                current = await self.uow.documents.current_document(target_id)
                if current is None or current[0].project_id != project_id:
                    raise ValueError("document missing")
                doc, body = current
                title = doc.title
            else:
                title, body = "Investigation report", ""
            await self.uow.commit()
            if kind == "investigation_report":
                token = await self.tokens.token("incidents", ["incidents.reports.read"])
                response = await self.http.get(
                    f"{cfg.incidents.url.rstrip('/')}/internal/v1/investigations/{target_id}/report",
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=cfg.incidents.timeout,
                )
                response.raise_for_status()
                title, body = format_report_payload(response.json(), project_id)
                if len(body.encode()) > 1048576:
                    raise ValueError("report exceeds PDF input limit")
            stop = Event()
            try:
                data = await asyncio.wait_for(
                    asyncio.to_thread(render_pdf, title, body, cfg.pdf.max_pages, stop),
                    timeout=cfg.pdf.render_timeout_seconds,
                )
            except asyncio.CancelledError, TimeoutError:
                stop.set()
                raise
            if len(data) > 26214400:
                raise ValueError("PDF exceeds file size limit")
            # Each delivery owns its object so a concurrent delivery cannot overwrite the result.
            if await self.uow.projects.lock_project(project_id) is not None:
                await self.uow.rollback()
                return
            item = await self.uow.exports.get_export(export_id, lock=True)
            if item is None or item.status in {"ready", "failed"}:
                await self.uow.rollback()
                return
            if await self.uow.files.pdf_attempt(export_id) is not None:
                raise TransientError
            if not await self.uow.quotas.reserve(
                project_id,
                actor,
                len(data),
                cfg.service.project_quota_bytes,
                cfg.service.user_quota_bytes,
            ):
                await self._fail(message, export_id, "quota exceeded")
                return
            file_id = uuid4()
            key = export_key(project_id, file_id)
            self.uow.files.add(
                File(
                    id=file_id,
                    project_id=project_id,
                    bucket=self.storage.bucket,
                    key=key,
                    file_name=f"{kind}-{target_id}.pdf",
                    mime="application/pdf",
                    size=len(data),
                    sha256=hashlib.sha256(data).hexdigest(),
                    status="pending",
                    uploaded_by=actor,
                    target_type="export",
                    target_id=export_id,
                )
            )
            await self.uow.commit()
            await self.storage.put(key, data, "application/pdf")
            if await self.uow.projects.lock_project(project_id) is not None:
                # Успешный PUT тоже подтверждает наличие ключа. Сначала сохраняем
                # прогресс, чтобы падение после компенсации не оставило вечный pending.
                await self.uow.projects.mark_listed(project_id, [key])
                await self.uow.commit()
                await self.storage.delete(key)
                return
            item = await self.uow.exports.get_export(export_id, lock=True)
            file = await self.uow.files.get_file(file_id, lock=True)
            if file is not None and file.status == "pending":
                if (
                    item is None
                    or item.status in {"ready", "failed"}
                    or not await self.uow.accept_message("content.pdf_render", message)
                ):
                    file.status = "deleting_pending"
                    await self.uow.commit()
                    return
                file.status = "ready"
                await self.uow.quotas.mark_used(file)
                item.status, item.file_id, item.finished_at = (
                    "ready",
                    file_id,
                    datetime.now(UTC),
                )
                await self._finished(message, item, file_id, None)
                await self.uow.commit()
                return
            # Обычная уборка могла удалить просроченную попытку во время PUT.
            await self.uow.rollback()
            await self.storage.delete(key)
        except TransientError:
            await self.uow.rollback()
            if last_attempt:
                await self._fail(message, export_id, "PDF retry limit reached", exhausted=True)
                return
            raise
        except (
            httpx.TransportError,
            DependencyUnavailableError,
            BotoCoreError,
            ClientError,
            SQLAlchemyError,
        ) as exc:
            await self._abandon(file_id)
            if last_attempt:
                await self._fail(message, export_id, "PDF dependency unavailable")
                return
            raise TransientError from exc
        except httpx.HTTPStatusError as exc:
            if not last_attempt and (
                exc.response.status_code >= 500 or exc.response.status_code == 429
            ):
                raise TransientError from exc
            await self._fail(message, export_id, "report unavailable")
        except Exception:
            await self._abandon(file_id)
            await self._fail(message, export_id, "PDF rendering failed")

    async def _abandon(self, file_id: UUID | None) -> None:
        await self.uow.rollback()
        if file_id is not None:
            file = await self.uow.files.get_file(file_id, lock=True)
            if file is not None and file.status == "pending":
                file.status = "deleting_pending"
            await self.uow.commit()

    async def _recover(self, item: Export) -> Export | None:
        export_id = item.id
        previous = await self.uow.files.pdf_attempt(export_id)
        if previous is None:
            return item
        if previous.status == "pending" and previous.created_at > datetime.now(UTC) - timedelta(
            minutes=15
        ):
            raise TransientError
        previous.status = "deleting_pending"
        project_id, file_id, key = previous.project_id, previous.id, previous.key
        await self.uow.commit()
        await self.storage.delete(key)
        await self.uow.projects.acquire_project_lock(project_id)
        previous = await self.uow.files.get_file(file_id, lock=True)
        if previous is not None and previous.status == "deleting_pending":
            await self.uow.quotas.release(previous)
            await self.uow.files.delete(previous)
        await self.uow.commit()
        return await self.uow.exports.get_export(export_id, lock=True)

    async def _fail(
        self, message: MessageV1, export_id: UUID, reason: str, *, exhausted: bool = False
    ) -> None:
        await self.uow.rollback()
        item = await self.uow.exports.get_export(export_id, lock=True)
        if item is None or item.status in {"ready", "failed"}:
            await self.uow.rollback()
            return
        pending = await self.uow.files.pdf_attempt(export_id)
        if pending is not None and pending.status == "pending":
            if not exhausted:
                await self.uow.rollback()
                return
            # Последняя доставка после падения во время PUT: нет следующего
            # повтора, который мог бы забрать оставленный резерв.
            pending.status = "deleting_pending"
        if not await self.uow.accept_message("content.pdf_render", message):
            await self.uow.rollback()
            return
        item.status, item.error, item.finished_at = (
            "failed",
            reason,
            datetime.now(UTC),
        )
        await self._finished(message, item, None, item.error)
        await self.uow.commit()

    async def _finished(
        self,
        source: MessageV1,
        item: Export,
        file_id: UUID | None,
        error: str | None,
    ) -> None:
        kind = "export.completed" if file_id else "export.failed"
        data = {
            "export_id": str(item.id),
            "requested_by": str(item.requested_by),
            "file_id": str(file_id) if file_id else None,
            "error": error,
        }
        await self.uow.enqueue(
            source.caused(kind, "content", data), Destination.event("content", kind)
        )
        await self.uow.enqueue(
            source.caused(kind, "content", data),
            Destination.live("content", f"user.{item.requested_by}"),
        )
