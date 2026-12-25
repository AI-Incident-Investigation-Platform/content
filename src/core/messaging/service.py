from uuid import UUID

from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.models import File
from src.core.db.uow import UnitOfWork


class ContentEvents:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    def file_audit(self, action: str, actor: UUID, file: File) -> None:
        self.uow.files.audit(action, actor, file)

    async def publish(
        self,
        kind: str,
        project_id: UUID,
        actor: UUID,
        data: dict,
        aggregate_id: UUID,
        version: int,
    ) -> None:
        message = MessageV1.event(
            kind,
            "content",
            data,
            project_id=project_id,
            aggregate_type="document",
            aggregate_id=aggregate_id,
            aggregate_version=version,
            actor=Actor(kind="user", id=str(actor)),
        )
        await self.uow.enqueue(message, Destination.live("content", f"project.{project_id}"))
