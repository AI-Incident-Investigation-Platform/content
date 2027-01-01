from uuid import UUID

from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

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

    @staticmethod
    def visible(project_id: InstrumentedAttribute[UUID]) -> ColumnElement[bool]:
        return ~select(ProjectTombstone).where(ProjectTombstone.project_id == project_id).exists()

    async def acquire_project_lock(self, project_id: UUID) -> None:
        await self._session.execute(
            select(func.pg_advisory_xact_lock(func.hashtextextended(str(project_id), 0)))
        )

    async def lock_project(self, project_id: UUID) -> ProjectTombstone | None:
        await self.acquire_project_lock(project_id)
        return await self._session.get(ProjectTombstone, project_id)

    def add_tombstone(self, tombstone: ProjectTombstone) -> None:
        self._session.add(tombstone)

    async def mark_listed(self, project_id: UUID, keys: list[str]) -> None:
        await self._session.execute(
            update(File)
            .where(
                File.project_id == project_id,
                File.key.in_(keys),
                File.status.in_(("pending", "ready")),
            )
            .values(status="deleting_" + File.status)
        )

    async def has_pending(self, project_id: UUID) -> bool:
        pending = select(File.id).where(File.project_id == project_id, File.status == "pending")
        return bool(await self._session.scalar(select(pending.exists())))

    async def delete_project(self, project_id: UUID) -> None:
        for model in (Export, File, Document, Quota, IdempotencyKey, AuditEvent):
            await self._session.execute(delete(model).where(model.project_id == project_id))
