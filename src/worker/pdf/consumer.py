from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import commands_exchange
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer

from src.core.config import cfg
from src.worker.pdf.service import PdfService


def pdf_queue_spec() -> QueueSpec:
    return QueueSpec(
        name="content.pdf-render",
        bindings=[Binding(commands_exchange("content"), "direct", "pdf.render")],
        prefetch=cfg.pdf.queue_prefetch,
        max_length=cfg.pdf.queue_max_messages,
    )


async def start_pdf_consumer(channel: AbstractChannel, container: AsyncContainer) -> None:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            service = await scope.get(PdfService)
            await service.handle(message)

    await Consumer(channel, pdf_queue_spec(), handle).start()
