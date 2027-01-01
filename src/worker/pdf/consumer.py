from contextlib import AbstractAsyncContextManager

from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import Binding, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import commands_exchange
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.core.db.connection import PostgresConnectionRefused
from src.core.messaging.consumer import consuming
from src.worker.pdf.service import PdfService


def pdf_queue_spec() -> QueueSpec:
    return QueueSpec(
        name="content.pdf-render",
        bindings=[Binding(commands_exchange("content"), "direct", "pdf.render")],
        prefetch=cfg.pdf.queue_prefetch,
        max_length=cfg.pdf.queue_max_messages,
        transient=(TransientError, SQLAlchemyError, PostgresConnectionRefused),
    )


def pdf_consumer(
    channel: AbstractChannel, container: AsyncContainer
) -> AbstractAsyncContextManager[None]:
    spec = pdf_queue_spec()

    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            service = await scope.get(PdfService)
            await service.handle(message, last_attempt=attempt >= spec.max_attempts)

    return consuming(channel, spec, handle)
