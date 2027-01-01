from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.core.config import cfg
from src.core.db.connection import check_connection, connect
from src.core.db.uow import UnitOfWork


class DatabaseProvider(Provider):
    def __init__(self, pool_size: int) -> None:
        super().__init__()
        self._pool_size = pool_size

    @provide(scope=Scope.APP)
    async def engine(self) -> AsyncIterator[AsyncEngine]:
        engine = create_async_engine(
            cfg.database.async_database_url,
            pool_size=self._pool_size,
            max_overflow=cfg.database.max_overflow,
            pool_timeout=cfg.database.pool_timeout,
        )
        event.listen(engine.sync_engine, "do_connect", connect)
        event.listen(engine.sync_engine, "checkout", check_connection)
        try:
            yield engine
        finally:
            await engine.dispose()

    @provide(scope=Scope.APP)
    def session_factory(self, engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
        return async_sessionmaker(engine, expire_on_commit=False)

    @provide(scope=Scope.REQUEST)
    async def session(
        self, sessions: async_sessionmaker[AsyncSession]
    ) -> AsyncIterator[AsyncSession]:
        async with sessions() as session:
            yield session

    uow = provide(UnitOfWork, scope=Scope.REQUEST)
