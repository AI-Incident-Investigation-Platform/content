from uuid import UUID

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.models import File, Quota


class QuotaRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def reserve(
        self, project_id: UUID, actor: UUID, size: int, project_limit: int, user_limit: int
    ) -> bool:
        scopes = [("project", project_id, project_limit), ("user", actor, user_limit)]
        async with self._session.begin_nested() as reservation:
            if not await self._reserve_scopes(project_id, size, scopes):
                await reservation.rollback()
                return False
        return True

    async def _reserve_scopes(
        self, project_id: UUID, size: int, scopes: list[tuple[str, UUID, int]]
    ) -> bool:
        for scope, owner, _ in scopes:
            await self._session.execute(
                insert(Quota)
                .values(
                    project_id=project_id,
                    scope=scope,
                    owner_id=owner,
                    used_bytes=0,
                    reserved_bytes=0,
                )
                .on_conflict_do_nothing()
            )
        for scope, owner, limit in scopes:
            result = await self._session.execute(
                update(Quota)
                .where(
                    Quota.project_id == project_id,
                    Quota.scope == scope,
                    Quota.owner_id == owner,
                    Quota.used_bytes + Quota.reserved_bytes + size <= limit,
                )
                .values(reserved_bytes=Quota.reserved_bytes + size)
            )
            if getattr(result, "rowcount", 0) != 1:
                return False
        return True

    async def mark_used(self, file: File) -> None:
        for scope, owner in (("project", file.project_id), ("user", file.uploaded_by)):
            await self._session.execute(
                update(Quota)
                .where(
                    Quota.project_id == file.project_id,
                    Quota.scope == scope,
                    Quota.owner_id == owner,
                )
                .values(
                    reserved_bytes=Quota.reserved_bytes - file.size,
                    used_bytes=Quota.used_bytes + file.size,
                )
            )

    async def release(self, file: File) -> None:
        column = (
            Quota.used_bytes if file.status in {"ready", "deleting_ready"} else Quota.reserved_bytes
        )
        for scope, owner in (("project", file.project_id), ("user", file.uploaded_by)):
            await self._session.execute(
                update(Quota)
                .where(
                    Quota.project_id == file.project_id,
                    Quota.scope == scope,
                    Quota.owner_id == owner,
                )
                .values({column: column - file.size})
            )
