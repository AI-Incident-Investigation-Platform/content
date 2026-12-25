import asyncio
import gc
import os
import signal
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

import aio_pika
import uvicorn
from aiip_kit.messaging.consumer import declare_topology
from aiip_kit.outbox.relay import OutboxRelay
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider
from sqlalchemy.ext.asyncio import AsyncEngine

from src.api import router
from src.api.documents.v1.router import internal_router
from src.api.exc.handler import ApiErrorHandler
from src.api.health.router import router as health_router
from src.core.config import cfg
from src.core.di.database import DatabaseProvider
from src.core.di.messaging import MessagingProvider
from src.core.di.security import SecurityProvider
from src.core.di.services import ApiProvider, PdfProvider
from src.core.di.storage import StorageProvider
from src.core.observability import (
    instrument_database,
    setup_http_observability,
    setup_logging,
    setup_tracing,
)
from src.core.storage import ObjectStorage
from src.worker.cleanup.consumer import cleanup_consumer, run_cleanup
from src.worker.pdf.consumer import pdf_consumer, pdf_queue_spec


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    setup_logging()
    container: AsyncContainer = app.state.dishka_container
    tracer: TracerProvider | None = app.state.tracer
    stop = asyncio.Event()
    wake = asyncio.Event()
    async with AsyncExitStack() as cleanup:
        if tracer is not None:
            cleanup.callback(tracer.shutdown)
        cleanup.push_async_callback(container.close)
        cfg.check_required(pdf=False)
        engine = await container.get(AsyncEngine)
        if tracer is not None:
            instrument_database(engine, tracer)
        await container.get(ObjectStorage)
        relay = await container.get(OutboxRelay)
        connection = await aio_pika.connect_robust(cfg.rabbitmq.url)
        cleanup.push_async_callback(connection.close)
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await declare_topology(channel, pdf_queue_spec())
        await cleanup.enter_async_context(cleanup_consumer(channel, container))

        gc.collect()
        gc.freeze()
        tasks = (
            asyncio.create_task(
                relay.run(stop, cfg.database.async_database_url, channels={"file_cleanup": wake}),
                name="outbox",
            ),
            asyncio.create_task(run_cleanup(container, stop, wake), name="cleanup"),
        )
        try:
            yield
        finally:
            stop.set()
            _, pending = await asyncio.wait(tasks, timeout=cfg.service.shutdown_timeout)
            for task in pending:
                task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for task, result in zip(tasks, results, strict=True):
                if task in pending and isinstance(result, asyncio.CancelledError):
                    continue
                if isinstance(result, BaseException):
                    raise result


def create_app(container: AsyncContainer | None = None) -> FastAPI:
    app = FastAPI(title="AIIP content", version=cfg.service.version, lifespan=lifespan)
    app.include_router(router)
    app.include_router(internal_router)
    app.include_router(health_router)
    ApiErrorHandler.register(app)
    setup_http_observability(app)
    app.state.tracer = None
    if container is None:
        container = make_async_container(
            DatabaseProvider(pool_size=cfg.database.api_pool_size),
            SecurityProvider(),
            StorageProvider(),
            MessagingProvider(),
            ApiProvider(),
        )
        app.state.tracer = setup_tracing(app, cfg.tracing.otlp_endpoint)
    setup_dishka(container, app)
    return app


async def run_pdf() -> None:
    setup_logging()
    cfg.check_required(pdf=True)
    container = make_async_container(
        DatabaseProvider(pool_size=cfg.database.worker_pool_size),
        SecurityProvider(),
        StorageProvider(),
        PdfProvider(),
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    async with AsyncExitStack() as cleanup:
        cleanup.push_async_callback(container.close)
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
            cleanup.callback(loop.remove_signal_handler, sig)
        await container.get(AsyncEngine)
        await container.get(ObjectStorage)
        connection = await aio_pika.connect_robust(cfg.rabbitmq.url)
        cleanup.push_async_callback(connection.close)
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await cleanup.enter_async_context(pdf_consumer(channel, container))
        await stop.wait()


def main() -> None:
    if os.environ.get("CONTENT_ROLE") == "pdf":
        asyncio.run(run_pdf())
    else:
        uvicorn.run(
            create_app(),
            lifespan="on",
            host=cfg.service.bind_host,
            port=cfg.service.port,
            workers=1,
        )
