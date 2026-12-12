import asyncio
from contextlib import suppress

from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import events_exchange
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.worker.cleanup.service import CleanupService


async def start_cleanup_consumer(channel: AbstractChannel, container: AsyncContainer) -> None:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            service = await scope.get(CleanupService)
            await service.project_deleting(message)

    await Consumer(
        channel,
        QueueSpec(
            name="content.projects-events",
            bindings=[Binding(events_exchange("projects"), "topic", "project.deleting")],
            transient=(TransientError, SQLAlchemyError),
        ),
        handle,
    ).start()


async def run_cleanup(container: AsyncContainer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        async with container() as scope:
            service = await scope.get(CleanupService)
            await service.clean_pending()
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=cfg.service.cleanup_poll_interval)
