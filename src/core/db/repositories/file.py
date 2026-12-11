from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import File


class FileRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_file(self, file_id: UUID, lock: bool = False) -> File | None:
        if lock:
            return (
                await self._session.scalars(
                    select(File)
                    .where(File.id == file_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).one_or_none()
        return await self._session.get(File, file_id)

    def add(self, file: File) -> None:
        self._session.add(file)

    async def delete(self, file: File) -> None:
        await self._session.delete(file)

    async def pending_expired(self) -> list[File]:
        return list(
            (
                await self._session.scalars(
                    select(File)
                    .where(
                        (File.status.in_(("deleting_pending", "deleting_ready")))
                        | (
                            (File.status == "pending")
                            & (File.created_at < datetime.now(UTC) - timedelta(days=1))
                        ),
                    )
                    .limit(100)
                    .with_for_update(skip_locked=True)
                )
            ).all()
        )
