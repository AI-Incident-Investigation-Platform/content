import asyncio
import hashlib
import io
import json
from datetime import UTC, datetime
from html import escape
from uuid import UUID, uuid4

import httpx
from aiip_kit.errors import TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from botocore.exceptions import BotoCoreError, ClientError
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.core.db.models import Export, File
from src.core.db.uow import UnitOfWork
from src.core.s3.keys import export_key
from src.core.storage import ObjectStorage


def render_pdf(title: str, body: str, max_pages: int = 100) -> bytes:
    output = io.BytesIO()
    styles = getSampleStyleSheet()
    story = [Paragraph(escape(title), styles["Title"]), Spacer(1, 12)]
    for line in body.splitlines() or [""]:
        story.append(Paragraph(escape(line) or "&nbsp;", styles["BodyText"]))
        story.append(Spacer(1, 5))

    def page_limit(canvas, document) -> None:
        if document.page > max_pages:
            raise ValueError("PDF page limit exceeded")

    SimpleDocTemplate(output, pagesize=(595, 842)).build(
        story, onFirstPage=page_limit, onLaterPages=page_limit
    )
    return output.getvalue()


def format_report_payload(payload: object, project_id: UUID) -> tuple[str, str]:
    if not isinstance(payload, dict):
        raise ValueError("invalid investigation report response")
    report = payload.get("report")
    incident = payload.get("incident")
    if not isinstance(report, dict) or not isinstance(incident, dict):
        raise ValueError("invalid investigation report response")
    if incident.get("project_id") != str(project_id):
        raise ValueError("investigation report belongs to a different project")
    incident_title = incident.get("title")
    title = (
        incident_title
        if isinstance(incident_title, str) and incident_title
        else "Investigation report"
    )
    lines = [f"Incident: {title}"]
    for key in ("severity", "status"):
        value = incident.get(key)
        if isinstance(value, str) and value:
            lines.append(f"{key.capitalize()}: {value}")
    lines.append("")
    for key, value in report.items():
        rendered = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        lines.append(f"{key}: {rendered}")
    return title, "\n".join(lines)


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

    async def handle(self, message: MessageV1) -> None:
        export_id = UUID(message.data["export_id"])
        try:
            item = await self.uow.exports.get_export(export_id, lock=True)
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
                doc = await self.uow.documents.get_document(target_id)
                if doc is None or doc.project_id != project_id:
                    raise ValueError("document missing")
                version = await self.uow.documents.get_version(doc.id, doc.current_version)
                if version is None:
                    raise ValueError("document version missing")
                title, body = doc.title, version.body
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
            data = await asyncio.wait_for(asyncio.to_thread(render_pdf, title, body), timeout=30)
            if len(data) > 26214400:
                raise ValueError("PDF exceeds file size limit")
            # Each delivery owns its object so a concurrent delivery cannot overwrite the result.
            file_id = uuid4()
            key = export_key(project_id, file_id)
            if await self.uow.projects.lock_project(project_id) is not None:
                await self.uow.rollback()
                return
            item = await self.uow.exports.get_export(export_id, lock=True)
            if item is None or item.status in {"ready", "failed"}:
                await self.uow.rollback()
                return
            if not await self.uow.quotas.reserve(
                project_id,
                actor,
                len(data),
                cfg.service.project_quota_bytes,
                cfg.service.user_quota_bytes,
            ):
                raise ValueError("quota exceeded")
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
                )
            )
            await self.uow.commit()
            await self.storage.put(key, data, "application/pdf")
            item = await self.uow.exports.get_export(export_id, lock=True)
            file = await self.uow.files.get_file(file_id, lock=True)
            if file is not None:
                if file.status != "pending":
                    await self.uow.rollback()
                    return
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
            # Project cleanup removed the metadata while this attempt was uploading.
            await self.uow.rollback()
            await self.storage.delete(key)
        except (
            httpx.ConnectError,
            httpx.TimeoutException,
            BotoCoreError,
            ClientError,
            SQLAlchemyError,
        ) as exc:
            raise TransientError from exc
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code >= 500:
                raise TransientError from exc
            await self._fail(message, export_id, exc)
        except Exception as exc:
            await self._fail(message, export_id, exc)

    async def _fail(self, message: MessageV1, export_id: UUID, exc: Exception) -> None:
        await self.uow.rollback()
        item = await self.uow.exports.get_export(export_id, lock=True)
        if (
            item is None
            or item.status in {"ready", "failed"}
            or not await self.uow.accept_message("content.pdf_render", message)
        ):
            await self.uow.rollback()
            return
        item.status, item.error, item.finished_at = (
            "failed",
            str(exc)[:500],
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
