from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import Attachment


class AttachmentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def has_immutable_attachment(self, file_id: UUID) -> bool:
        immutable = select(Attachment.file_id).where(
            Attachment.file_id == file_id,
            Attachment.target_type.in_(("incident", "review")),
        )
        return bool(await self._session.scalar(select(immutable.exists())))

    async def attach(self, file_id: UUID, target_type: str, target_id: UUID, actor: UUID) -> None:
        await self._session.execute(
            insert(Attachment)
            .values(
                file_id=file_id, target_type=target_type, target_id=target_id, attached_by=actor
            )
            .on_conflict_do_nothing()
        )

    async def detach(self, file_id: UUID, target_type: str, target_id: UUID) -> None:
        await self._session.execute(
            delete(Attachment).where(
                Attachment.file_id == file_id,
                Attachment.target_type == target_type,
                Attachment.target_id == target_id,
            )
        )
