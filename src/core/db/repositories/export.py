from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import Export


class ExportRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_export(self, export_id: UUID, lock: bool = False) -> Export | None:
        if lock:
            return (
                await self._session.scalars(
                    select(Export)
                    .where(Export.id == export_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).one_or_none()
        return await self._session.get(Export, export_id)

    def add(self, item: Export) -> None:
        self._session.add(item)
