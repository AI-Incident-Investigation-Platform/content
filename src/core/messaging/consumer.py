import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiip_kit.messaging.consumer import Consumer, Handler, QueueSpec, declare_topology
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage

from src.core.config import cfg


@asynccontextmanager
async def consuming(
    channel: AbstractChannel, spec: QueueSpec, handler: Handler
) -> AsyncIterator[None]:
    consumer = Consumer(channel, spec, handler)
    active: set[asyncio.Task[None]] = set()
    stopping = False

    async def deliver(incoming: AbstractIncomingMessage) -> None:
        if stopping:
            return  # Закрытие канала вернёт неподтверждённую доставку брокеру.
        task = asyncio.create_task(consumer.handle(incoming))
        active.add(task)
        try:
            await task
        finally:
            active.discard(task)

    await channel.set_qos(prefetch_count=spec.prefetch)
    queue = await declare_topology(channel, spec)
    tag = await queue.consume(deliver)
    try:
        yield
    finally:
        stopping = True
        try:
            async with asyncio.timeout(cfg.service.shutdown_timeout):
                await queue.cancel(tag)
                if active:
                    await asyncio.wait(active)
        except TimeoutError:
            pass
        finally:
            for task in active:
                task.cancel()
            await asyncio.gather(*active, return_exceptions=True)
