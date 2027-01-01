from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import AuditEvent, Export, File
from src.core.db.repositories.project_cleanup import ProjectCleanupRepository


class FileRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_file(self, file_id: UUID, lock: bool = False) -> File | None:
        query = select(File).where(
            File.id == file_id, ProjectCleanupRepository.visible(File.project_id)
        )
        if lock:
            query = query.with_for_update().execution_options(populate_existing=True)
        return await self._session.scalar(query)

    def add(self, file: File) -> None:
        self._session.add(file)

    def audit(self, action: str, actor: UUID, file: File) -> None:
        self._session.add(
            AuditEvent(
                project_id=file.project_id,
                actor_id=actor,
                action=action,
                resource_id=file.id,
                data={
                    "target_type": file.target_type,
                    "target_id": str(file.target_id) if file.target_id else None,
                },
            )
        )

    async def pdf_attempt(self, export_id: UUID) -> File | None:
        return await self._session.scalar(
            select(File)
            .where(
                File.target_type == "export",
                File.target_id == export_id,
                File.status.in_(("pending", "deleting_pending")),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    async def delete(self, file: File) -> None:
        await self._session.execute(
            update(Export).where(Export.file_id == file.id).values(file_id=None)
        )
        await self._session.delete(file)

    async def cleanup_schedule(self) -> tuple[datetime | None, bool]:
        visible = ProjectCleanupRepository.visible(File.project_id)
        oldest = select(func.min(File.created_at)).where(File.status == "pending", visible)
        deleting = select(File.id).where(
            File.status.in_(("deleting_pending", "deleting_ready")), visible
        )
        created_at, retry = (
            await self._session.execute(select(oldest.scalar_subquery(), deleting.exists()))
        ).one()
        return created_at, retry

    async def pending_expired(
        self, cutoff: datetime, limit: int, *, retry_deletions: bool = True
    ) -> list[File]:
        due = (File.status == "pending") & (File.created_at < cutoff)
        if retry_deletions:
            due |= File.status.in_(("deleting_pending", "deleting_ready"))
        return list(
            (
                await self._session.scalars(
                    select(File)
                    .where(due, ProjectCleanupRepository.visible(File.project_id))
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            ).all()
        )
