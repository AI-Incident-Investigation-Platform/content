from collections.abc import AsyncIterator

from aiip_kit.messaging.publisher import AmqpPublisher
from aiip_kit.outbox.relay import OutboxRelay
from dishka import Provider, Scope, provide
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.config import cfg
from src.core.db.models import outbox
from src.core.messaging.service import ContentEvents


class MessagingProvider(Provider):
    @provide(scope=Scope.APP)
    async def publisher(self, redis: Redis) -> AsyncIterator[AmqpPublisher]:
        publisher = AmqpPublisher(cfg.rabbitmq.url, revisions=redis)
        try:
            yield publisher
        finally:
            await publisher.close()

    @provide(scope=Scope.APP)
    def relay(
        self, sessions: async_sessionmaker[AsyncSession], publisher: AmqpPublisher
    ) -> OutboxRelay:
        return OutboxRelay(sessions, outbox, publisher)

    events = provide(ContentEvents, scope=Scope.REQUEST)
