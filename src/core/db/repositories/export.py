from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import Export, IdempotencyKey
from src.core.db.repositories.project_cleanup import ProjectCleanupRepository


class ExportRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_export(self, export_id: UUID, lock: bool = False) -> Export | None:
        query = select(Export).where(
            Export.id == export_id, ProjectCleanupRepository.visible(Export.project_id)
        )
        if lock:
            query = query.with_for_update().execution_options(populate_existing=True)
        return await self._session.scalar(query)

    def add(self, item: Export) -> None:
        self._session.add(item)

    async def creation_key(
        self, project_id: UUID, actor_id: UUID, key: str
    ) -> IdempotencyKey | None:
        return await self._session.get(IdempotencyKey, (project_id, actor_id, "export.create", key))

    def remember_creation(self, item: Export, key: str, digest: str, response: dict) -> None:
        self._session.add(
            IdempotencyKey(
                project_id=item.project_id,
                actor_id=item.requested_by,
                operation="export.create",
                key=key,
                request_hash=digest,
                response=response,
                expires_at=datetime.max.replace(tzinfo=UTC),
            )
        )
