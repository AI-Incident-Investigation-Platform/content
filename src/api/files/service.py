from uuid import UUID, uuid4

from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, PermissionDeniedError
from botocore.exceptions import BotoCoreError, ClientError

from src.api.exc.content import Conflict, Missing
from src.api.files.dto import DownloadData, UploadCreateData, UploadData
from src.core.config import cfg
from src.core.db.dto.file import FileDTO
from src.core.db.models import File
from src.core.db.uow import UnitOfWork
from src.core.messaging.service import ContentEvents
from src.core.s3.keys import export_key, upload_key
from src.core.storage import ObjectStorage
from src.core.targets.client import TargetClient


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

    async def create_upload(
        self, principal: Principal, data: UploadCreateData, targets: TargetClient
    ) -> UploadData:
        grant = await self._access.require(principal, data.project_id, "document.write")
        if data.target and data.target.type in {"incident", "review"}:
            permission = "incident.manage" if data.target.type == "incident" else "review.write"
            if not grant.has(permission):
                raise PermissionDeniedError(permission)
            await targets.require(data.project_id, data.target.type, data.target.id)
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

    async def complete_upload(
        self, principal: Principal, file_id: UUID, targets: TargetClient
    ) -> FileDTO:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.uploaded_by != principal.user_id or self._is_export(file):
            raise Missing
        snapshot = FileDTO.from_orm(file)
        target_type, target_id = file.target_type, file.target_id
        await self.uow.rollback()
        grant = await self._access.require(principal, snapshot.project_id, "document.write")
        if snapshot.status == "pending" and target_type in {"incident", "review"}:
            permission = "incident.manage" if target_type == "incident" else "review.write"
            if not grant.has(permission):
                raise PermissionDeniedError(permission)
            if target_id is None:
                raise Missing
            await targets.require(snapshot.project_id, target_type, target_id)
        if snapshot.status == "pending" and not await self._storage.verify(
            snapshot.key, snapshot.size, snapshot.sha256
        ):
            raise Conflict("uploaded object size or SHA-256 differs")
        if await self.uow.projects.lock_project(snapshot.project_id) is not None:
            raise Missing
        file = await self.uow.files.get_file(file_id, lock=True)
        if (
            file is None
            or file.uploaded_by != principal.user_id
            or (file.project_id, file.target_type, file.target_id)
            != (snapshot.project_id, target_type, target_id)
        ):
            raise Missing
        if file.status in {"deleting_pending", "deleting_ready"}:
            raise Missing
        if file.status == "pending":
            if file.target_type == "document" and file.target_id:
                await self._check_document(file.project_id, file.target_id)
            file.status = "ready"
            await self.uow.quotas.mark_used(file)
            if file.target_type and file.target_id:
                await self.uow.attachments.attach(
                    file.id, file.target_type, file.target_id, principal.user_id
                )
            self._events.file_audit("file.ready", principal.user_id, file)
            await self.uow.commit()
        return FileDTO.from_orm(file)

    async def file_link(self, principal: Principal, file_id: UUID) -> DownloadData:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.status != "ready":
            raise Missing
        project_id, key = file.project_id, file.key
        if self._is_export(file):
            if file.uploaded_by != principal.user_id:
                raise Missing
            permission = "report.read"
        else:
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
        private = self._is_export(file)
        if private and (
            uploaded_by != principal.user_id or file.status not in {"ready", "deleting_ready"}
        ):
            raise Missing
        await self.uow.rollback()
        if private:
            await self._access.require(principal, project_id, "report.read")
        elif uploaded_by != principal.user_id:
            await self._access.require(principal, project_id, "document.write")
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None:
            raise Missing
        attachments = await self.uow.attachments.list_for_file(file_id)
        if any(a.target_type in {"incident", "review"} for a in attachments):
            raise Conflict("incident and review attachments are immutable")
        if file.status in {"ready", "pending"}:
            file.status = f"deleting_{file.status}"
            self._events.file_audit("file.deleted", principal.user_id, file)
        key = file.key
        await self.uow.commit()
        try:
            await self._storage.delete(key)
        except (BotoCoreError, ClientError) as exc:
            raise DependencyUnavailableError("s3") from exc
        await self.uow.projects.lock_project(project_id)
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None:
            return
        await self.uow.quotas.release(file)
        await self.uow.files.delete(file)
        await self.uow.commit()

    async def attachment(
        self,
        principal: Principal,
        target_type: str,
        target_id: UUID,
        file_id: UUID,
        targets: TargetClient,
        remove: bool = False,
    ) -> None:
        file = await self.uow.files.get_file(file_id)
        if file is None or file.status != "ready" or self._is_export(file):
            raise Missing
        project_id = file.project_id
        await self.uow.rollback()
        permission = {
            "incident": "incident.manage",
            "review": "review.write",
            "document": "document.write",
        }[target_type]
        await self._access.require(principal, project_id, permission)
        if not remove and target_type != "document":
            await targets.require(project_id, target_type, target_id)
        if await self.uow.projects.lock_project(project_id) is not None:
            raise Missing
        file = await self.uow.files.get_file(file_id, lock=True)
        if file is None or file.status != "ready" or file.project_id != project_id:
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
        doc = await self.uow.documents.get_document(document_id, lock=True)
        if doc is None or doc.project_id != project_id:
            raise Missing

    @staticmethod
    def _is_export(file: File) -> bool:
        return file.key == export_key(file.project_id, file.id)
