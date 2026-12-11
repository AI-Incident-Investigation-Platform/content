from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import (
    AuditEvent,
    Document,
    Export,
    File,
    IdempotencyKey,
    ProjectTombstone,
    Quota,
)


class ProjectCleanupRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def lock_project(self, project_id: UUID) -> ProjectTombstone | None:
        await self._session.execute(
            select(func.pg_advisory_xact_lock(func.hashtextextended(str(project_id), 0)))
        )
        return await self._session.get(ProjectTombstone, project_id)

    def add_tombstone(self, tombstone: ProjectTombstone) -> None:
        self._session.add(tombstone)

    async def delete_project(self, project_id: UUID) -> None:
        for model in (Export, File, Document, Quota, IdempotencyKey, AuditEvent):
            await self._session.execute(delete(model).where(model.project_id == project_id))
