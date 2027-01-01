from datetime import UTC, datetime, timedelta

from aiip_kit.errors import TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from botocore.exceptions import BotoCoreError, ClientError

from src.core.config import cfg
from src.core.db.models import ProjectTombstone
from src.core.db.uow import UnitOfWork
from src.core.storage import ObjectStorage


class CleanupService:
    def __init__(self, uow: UnitOfWork, storage: ObjectStorage) -> None:
        self.uow = uow
        self._storage = storage

    @staticmethod
    def retention() -> timedelta:
        return timedelta(
            seconds=max(cfg.service.pending_upload_retention_seconds, cfg.s3.upload_url_ttl_seconds)
        )

    async def clean_pending(self, *, retry_deletions: bool = True) -> int:
        cutoff = datetime.now(UTC) - self.retention()
        files = await self.uow.files.pending_expired(
            cutoff, cfg.service.cleanup_batch_size, retry_deletions=retry_deletions
        )
        pending = [(file.id, file.key, file.project_id) for file in files]
        for expired in files:
            if expired.status == "pending":
                expired.status = "deleting_pending"
        await self.uow.commit()
        deleted = 0
        for file_id, key, project_id in pending:
            try:
                await self._storage.delete(key)
            except BotoCoreError, ClientError:
                continue
            await self.uow.projects.acquire_project_lock(project_id)
            file = await self.uow.files.get_file(file_id, lock=True)
            if file is None or file.status not in {"deleting_pending", "deleting_ready"}:
                await self.uow.rollback()
                continue
            await self.uow.quotas.release(file)
            await self.uow.files.delete(file)
            await self.uow.commit()
            deleted += 1
        return deleted

    async def project_deleting(self, message: MessageV1) -> None:
        project_id = message.project_id
        version = message.lifecycle_version
        if (
            project_id is None
            or version is None
            or message.producer != "projects"
            or message.data.get("project_id") != str(project_id)
            or message.data.get("lifecycle_version") != version
        ):
            raise ValueError("Некорректное событие удаления проекта")
        participants = message.data.get("participants")
        if isinstance(participants, list) and "content" not in participants:
            return
        tombstone = await self.uow.projects.lock_project(project_id)
        now = datetime.now(UTC)
        if tombstone is None:
            tombstone = ProjectTombstone(
                project_id=project_id, lifecycle_version=version, deleting_since=now
            )
            self.uow.projects.add_tombstone(tombstone)
        elif tombstone.lifecycle_version != version:
            await self.uow.rollback()
            return
        not_before = tombstone.deleting_since + timedelta(seconds=cfg.s3.upload_url_ttl_seconds)
        if now < not_before:
            # Следующий запрос пришлёт projects.maintain, пока участник не подтвердил очистку.
            await self.uow.commit()
            return
        # Проверка до LIST: другая реплика может увидеть PUT и пометить ключ
        # после нашего пустого ответа, но ещё не успеть удалить объект.
        pending = await self.uow.projects.has_pending(project_id)
        await self.uow.commit()
        try:
            while keys := await self._storage.project_keys(project_id):
                # После сбоя между DELETE и commit пустой LIST уже не докажет, что PUT был.
                await self.uow.projects.mark_listed(project_id, keys)
                if pending:
                    pending = await self.uow.projects.has_pending(project_id)
                await self.uow.commit()
                await self._storage.delete_keys(keys)
        except (BotoCoreError, ClientError) as exc:
            raise TransientError from exc
        if pending:
            return
        await self.uow.projects.acquire_project_lock(project_id)
        if not await self.uow.accept_message("content.project_deleting", message):
            await self.uow.rollback()
            return
        await self.uow.projects.delete_project(project_id)
        ack = message.caused(
            "cleanup.completed",
            "content",
            {
                "project_id": str(project_id),
                "lifecycle_version": version,
                "participant": "content",
            },
            kind="command",
        )
        await self.uow.enqueue(ack, Destination.command("projects", "cleanup.completed"))
        await self.uow.commit()
