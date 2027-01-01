import asyncio
import json
import logging
import time
from datetime import UTC, datetime

from fastapi import FastAPI, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from opentelemetry.sdk.resources import SERVICE_NAME, SERVICE_VERSION, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.core.config import cfg

REQUESTS = Counter("content_http_requests_total", "HTTP requests", ["method", "route", "status"])
DURATION = Histogram("content_http_request_seconds", "HTTP request duration", ["method", "route"])


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        context = trace.get_current_span().get_span_context()
        return json.dumps(
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "level": record.levelname,
                "service_version": cfg.service.version,
                "logger": record.name,
                "message": record.getMessage(),
                "trace_id": f"{context.trace_id:032x}" if context.is_valid else None,
            },
            ensure_ascii=False,
        )


def setup_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)


class MetricsMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in {"/metrics", "/health", "/ready"}:
            await self._app(scope, receive, send)
            return
        start = time.monotonic()
        status: int | None = None
        fallback = "500"

        async def observe(message: Message) -> None:
            nonlocal status
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]

        try:
            await self._app(scope, receive, observe)
        except asyncio.CancelledError:
            fallback = "cancelled"
            logging.getLogger(__name__).warning(
                "HTTP-запрос отменён, отправленный статус: %s",
                status,
                extra={"event": "http.cancelled", "status_code": status},
            )
            raise
        except Exception as exc:
            logging.getLogger(__name__).error(
                "HTTP-запрос прерван: %s, отправленный статус: %s",
                type(exc).__name__,
                status,
                extra={"event": "http.request", "status_code": status or 500},
            )
            raise
        finally:
            name = getattr(scope.get("route"), "path", "unmatched")
            label = str(status) if status is not None else fallback
            REQUESTS.labels(scope["method"], name, label).inc()
            DURATION.labels(scope["method"], name).observe(time.monotonic() - start)


def setup_http_observability(app: FastAPI) -> None:
    app.add_middleware(MetricsMiddleware)

    @app.get("/metrics", include_in_schema=False)
    async def metrics_endpoint() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def setup_tracing(app: FastAPI, otlp_endpoint: str | None) -> TracerProvider | None:
    if not otlp_endpoint:
        return None
    provider = TracerProvider(
        resource=Resource.create(
            {SERVICE_NAME: cfg.service.name, SERVICE_VERSION: cfg.service.version}
        )
    )
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{otlp_endpoint.rstrip('/')}/v1/traces"))
    )
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(
        app, excluded_urls="/health,/ready,/metrics", tracer_provider=provider
    )
    HTTPXClientInstrumentor().instrument(tracer_provider=provider)
    return provider


def instrument_database(engine: AsyncEngine, tracer: TracerProvider) -> None:
    SQLAlchemyInstrumentor().instrument(engine=engine.sync_engine, tracer_provider=tracer)
