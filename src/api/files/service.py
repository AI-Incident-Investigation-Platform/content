from uuid import UUID, uuid4

from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError
from botocore.exceptions import BotoCoreError, ClientError

from src.api.exc.content import Conflict, Missing
from src.api.files.dto import DownloadData, UploadCreateData, UploadData
from src.core.config import cfg
from src.core.db.dto.file import FileDTO
from src.core.db.models import File
from src.core.db.uow import UnitOfWork
from src.core.messaging.service import ContentEvents
from src.core.s3.keys import upload_key
from src.core.storage import ObjectStorage


class FilesService:
    def __init__(
        self,
        uow: UnitOfWork,
        access: DragonflyAccessChecker,
        storage: ObjectStorage,
        events: ContentEvents,
    ) -> None:
        self.uow = uow
        self._access = access
        self._storage = storage
        self._events = events

    async def create_upload(self, principal: Principal, data: UploadCreateData) -> UploadData:
        await self._access.require(principal, data.project_id, "document.write")
        if data.target and data.target.type in {"incident", "review"}:
            await self._access.require(
                principal,
                data.project_id,
                "incident.manage" if data.target.type == "incident" else "review.write",
            )
        file_id = uuid4()
        key = upload_key(data.project_id, file_id)
        if await self.uow.projects.lock_project(data.project_id) is not None:
            raise Missing
        if data.target and data.target.type == "document":
            await self._check_document(data.project_id, data.target.id)
        if not await self.uow.quotas.reserve(
            data.project_id,
            principal.user_id,
            data.size,
            cfg.service.project_quota_bytes,
            cfg.service.user_quota_bytes,
        ):
            raise Conflict("quota exceeded")
        self.uow.files.add(
            File(
                id=file_id,
                project_id=data.project_id,
                bucket=self._storage.bucket,
                key=key,
                file_name=data.file_name,
                mime=data.mime,
                size=data.size,
                sha256=data.sha256.lower(),
                status="pending",
                uploaded_by=principal.user_id,
                target_type=data.target.type if data.target else None,
                target_id=data.target.id if data.target else None,
            )
        )

        url, headers, expires = await self._storage.upload_url(key, data.mime)
        await self.uow.commit()
        return UploadData(file_id, url, headers, expires)

    async def complete_upload(self, principal: Principal, file_id: UUID) -> FileDTO:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.uploaded_by != principal.user_id:
            raise Missing
        snapshot = FileDTO.from_orm(file)
        await self.uow.rollback()
        await self._access.require(principal, snapshot.project_id, "document.write")
        if snapshot.status == "pending" and not await self._storage.verify(
            snapshot.key, snapshot.size, snapshot.sha256
        ):
            raise Conflict("uploaded object size or SHA-256 differs")
        if await self.uow.projects.lock_project(snapshot.project_id) is not None:
            raise Missing
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None or file.uploaded_by != principal.user_id:
            raise Missing
        if file.status in {"deleting_pending", "deleting_ready"}:
            raise Missing
        if file.status == "pending":
            file.status = "ready"
            await self.uow.quotas.mark_used(file)
            if file.target_type and file.target_id:
                if file.target_type == "document":
                    await self._check_document(file.project_id, file.target_id)
                await self.uow.attachments.attach(
                    file.id, file.target_type, file.target_id, principal.user_id
                )
            await self._event("file.ready", principal, file)
            await self.uow.commit()
        return FileDTO.from_orm(file)

    async def file_link(self, principal: Principal, file_id: UUID) -> DownloadData:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.status != "ready":
            raise Missing
        project_id, key = file.project_id, file.key
        attachments = await self.uow.attachments.list_for_file(file_id)
        permission = (
            "report.read"
            if any(a.target_type in {"incident", "review"} for a in attachments)
            else "project.read"
        )
        await self.uow.rollback()
        await self._access.require(principal, project_id, permission)
        url, expires = await self._storage.download_url(key)
        return DownloadData(url, expires)

    async def delete_file(self, principal: Principal, file_id: UUID) -> None:
        file = await self.uow.files.get_file(file_id)
        if file is None:
            raise Missing
        project_id, uploaded_by = file.project_id, file.uploaded_by
        await self.uow.rollback()
        if uploaded_by != principal.user_id:
            await self._access.require(principal, project_id, "document.write")
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None:
            raise Missing
        attachments = await self.uow.attachments.list_for_file(file_id)
        if any(a.target_type in {"incident", "review"} for a in attachments):
            raise Conflict("incident and review attachments are immutable")
        if file.status == "ready":
            file.status = "deleting_ready"
        elif file.status == "pending":
            file.status = "deleting_pending"
        key = file.key
        await self.uow.commit()
        try:
            await self._storage.delete(key)
        except (BotoCoreError, ClientError) as exc:
            raise DependencyUnavailableError("s3") from exc
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None:
            return
        await self.uow.quotas.release(file)
        await self.uow.files.delete(file)
        await self._event("file.deleted", principal, file)
        await self.uow.commit()

    async def attachment(
        self,
        principal: Principal,
        target_type: str,
        target_id: UUID,
        file_id: UUID,
        remove: bool = False,
    ) -> None:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.status != "ready":
            raise Missing
        project_id = file.project_id
        await self.uow.rollback()
        permission = {
            "incident": "incident.manage",
            "review": "review.write",
            "document": "document.write",
        }[target_type]
        await self._access.require(principal, project_id, permission)
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None or file.status != "ready":
            raise Missing
        if target_type == "document":
            await self._check_document(file.project_id, target_id)
        if remove:
            if target_type in {"incident", "review"}:
                raise Conflict("incident and review attachments are immutable")
            await self.uow.attachments.detach(file_id, target_type, target_id)
        else:
            await self.uow.attachments.attach(file_id, target_type, target_id, principal.user_id)
        await self.uow.commit()

    async def _check_document(self, project_id: UUID, document_id: UUID) -> None:
        doc = await self.uow.documents.get_document(document_id)
        if doc is None or doc.project_id != project_id:
            raise Missing

    async def _event(self, kind: str, principal: Principal, file: File) -> None:
        await self._events.publish(
            kind,
            file.project_id,
            principal.user_id,
            {
                "file_id": str(file.id),
                "target_type": file.target_type,
                "target_id": str(file.target_id) if file.target_id else None,
            },
        )
