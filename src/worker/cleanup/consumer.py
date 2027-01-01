import asyncio
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta

from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import Binding, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import events_exchange
from aiip_kit.outbox.schedule import run_scheduled
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.core.db.connection import PostgresConnectionRefused
from src.core.messaging.consumer import consuming
from src.worker.cleanup.service import CleanupService


def cleanup_consumer(
    channel: AbstractChannel, container: AsyncContainer
) -> AbstractAsyncContextManager[None]:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            service = await scope.get(CleanupService)
            await service.project_deleting(message)

    return consuming(
        channel,
        QueueSpec(
            name="content.projects-events",
            bindings=[Binding(events_exchange("projects"), "topic", "project.deleting")],
            transient=(TransientError, SQLAlchemyError, PostgresConnectionRefused),
        ),
        handle,
    )


async def run_cleanup(container: AsyncContainer, stop: asyncio.Event, wake: asyncio.Event) -> None:
    retry_at: datetime | None = None

    async def process() -> float | None:
        nonlocal retry_at
        async with container() as scope:
            service = await scope.get(CleanupService)
            oldest, deleting = await service.uow.files.cleanup_schedule()
            now = datetime.now(UTC)
            expires = oldest + service.retention() if oldest is not None else None
            # Не конкурируем с HTTP-удалением при переходе файла в deleting_*.
            if not deleting:
                retry_at = None
            elif retry_at is None:
                retry_at = now + timedelta(seconds=cfg.service.cleanup_retry_seconds)
            deadline = min((t for t in (expires, retry_at) if t is not None), default=None)
            if deadline is None:
                return None
            if deadline > now:
                return (deadline - now).total_seconds()
            retry = retry_at is not None and retry_at <= now
            deleted = await service.clean_pending(retry_deletions=retry)
            if retry and deleted < cfg.service.cleanup_batch_size:
                retry_at = None
            # SKIP LOCKED может пропустить всю просроченную пачку.
            return 0 if deleted else min(1.0, cfg.service.cleanup_retry_seconds)

    await run_scheduled(stop, wake, process)
