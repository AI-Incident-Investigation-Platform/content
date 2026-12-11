from uuid import UUID

from aiip_kit.errors import TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination
from botocore.exceptions import BotoCoreError, ClientError

from src.core.db.uow import UnitOfWork
from src.core.storage import ObjectStorage


class CleanupService:
    def __init__(self, uow: UnitOfWork, storage: ObjectStorage) -> None:
        self.uow = uow
        self._storage = storage

    async def clean_pending(self) -> int:
        files = await self.uow.files.pending_expired()
        pending = [(file.id, file.key) for file in files]
        for expired in files:
            if expired.status == "pending":
                expired.status = "deleting_pending"
        await self.uow.commit()
        deleted = 0
        for file_id, key in pending:
            try:
                await self._storage.delete(key)
            except BotoCoreError, ClientError:
                continue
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
        project_id = UUID(message.data["project_id"])
        files = await self.uow.projects.list_project_files(project_id)
        keys = [file.key for file in files]
        await self.uow.rollback()
        for key in keys:
            try:
                await self._storage.delete(key)
            except (BotoCoreError, ClientError) as exc:
                raise TransientError from exc
        if not await self.uow.accept_message("content.project_deleting", message):
            await self.uow.rollback()
            return
        await self.uow.projects.delete_project(project_id)
        ack = message.caused(
            "cleanup.completed",
            "content",
            {
                "project_id": str(project_id),
                "lifecycle_version": message.data["lifecycle_version"],
                "participant": "content",
            },
            kind="command",
        )
        await self.uow.enqueue(ack, Destination.command("projects", "cleanup.completed"))
        await self.uow.commit()
