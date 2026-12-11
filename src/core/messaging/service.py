from uuid import UUID

from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.uow import UnitOfWork


class ContentEvents:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def publish(
        self,
        kind: str,
        project_id: UUID,
        actor: UUID,
        data: dict,
        aggregate_id: UUID | None = None,
        version: int | None = None,
    ) -> None:
        is_document = kind.startswith("document.")
        message = MessageV1.event(
            kind,
            "content",
            data,
            project_id=project_id,
            aggregate_type="document" if is_document else None,
            aggregate_id=aggregate_id,
            aggregate_version=version,
            actor=Actor(kind="user", id=str(actor)),
        )
        await self.uow.enqueue(message, Destination.event("content", kind))
        if is_document:
            await self.uow.enqueue(
                message.caused(
                    kind,
                    "content",
                    data,
                    aggregate_type="document",
                    aggregate_id=aggregate_id,
                    aggregate_version=version,
                ),
                Destination.live("content", f"project.{project_id}"),
            )
