from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import (
    AuditEvent,
    Document,
    Export,
    File,
    IdempotencyKey,
    Quota,
)


class ProjectCleanupRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_project_files(self, project_id: UUID) -> list[File]:
        rows = await self._session.scalars(select(File).where(File.project_id == project_id))
        return list(rows.all())

    async def delete_project(self, project_id: UUID) -> None:
        for model in (Export, File, Document, Quota, IdempotencyKey, AuditEvent):
            await self._session.execute(delete(model).where(model.project_id == project_id))
