import asyncio
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
from aiip_kit.access.model import Principal
from dishka import Provider, Scope, make_async_container
from fastapi import FastAPI
from redis.asyncio import Redis
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.types import Message, Receive, Send
from starlette.types import Scope as ASGIScope

from src.core.di.database import DatabaseProvider
from src.core.di.messaging import MessagingProvider
from src.core.di.security import SecurityProvider
from src.core.di.services import ApiProvider
from src.core.di.storage import StorageProvider
from src.core.observability import REQUESTS, setup_http_observability
from src.core.user_auth import JwtUserAuthenticator
from src.main import create_app


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-OPS-003")
@pytest.mark.parametrize("cancel", [True, False])
@pytest.mark.parametrize(
    ("phase", "label"), [("handler", "cancelled"), ("start", "cancelled"), ("body", "202")]
)
async def test_interrupted_response(
    phase: str, label: str, caplog: pytest.LogCaptureFixture, cancel: bool
) -> None:
    failure = asyncio.CancelledError() if cancel else RuntimeError("sensitive")
    app = FastAPI()
    setup_http_observability(app)

    @app.post("/export", status_code=202)
    async def export() -> None:
        if phase == "handler":
            raise failure

    async def interrupt(scope: ASGIScope, receive: Receive, send: Send) -> None:
        async def cut(message: Message) -> None:
            if message["type"] == f"http.response.{phase}":
                raise failure
            await send(message)

        await app(scope, receive, cut)

    if not cancel and phase != "body":
        label = "500"
    counter = REQUESTS.labels("POST", "/export", label)
    before = counter._value.get()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=interrupt), base_url="http://test"
    ) as client:
        with pytest.raises(type(failure)):
            await client.post("/export")
    assert counter._value.get() == before + 1
    (record,) = [r for r in caplog.records if r.name == "src.core.observability"]
    assert record.__dict__["event"] == ("http.cancelled" if cancel else "http.request")
    assert "sensitive" not in record.getMessage()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-OPS-001")
async def test_readiness_recovers_after_pool_and_cache_timeouts() -> None:
    engine = MagicMock(spec=AsyncEngine)
    engine.connect.return_value.__aenter__.return_value.execute = AsyncMock()
    redis = AsyncMock(spec=Redis)
    redis.ping = AsyncMock(side_effect=[RedisTimeout("diagnostic"), False, True])
    resources = Provider(scope=Scope.APP)
    resources.from_context(AsyncEngine)
    resources.from_context(Redis)
    container = make_async_container(resources, context={AsyncEngine: engine, Redis: redis})
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
        ) as client:
            for error in (PoolTimeout("diagnostic"), None, None):
                engine.connect.side_effect = error
                response = await client.get("/ready")
                assert response.status_code == 503
                assert response.json()["error"]["code"] == "dependency_unavailable"
                assert "diagnostic" not in response.text
            assert (await client.get("/ready")).status_code == 200
            assert redis.ping.await_count == 3
            assert engine.connect.call_count == 4
    finally:
        await container.close()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-010")
async def test_patch_requires_if_match_before_mutation() -> None:
    class Authenticator(JwtUserAuthenticator):
        def __init__(self) -> None:
            pass

        async def authenticate(self, authorization: str | None) -> Principal:
            return Principal(user_id=uuid4(), session_id=uuid4())

    auth = Provider()
    auth.provide(Authenticator, provides=JwtUserAuthenticator, scope=Scope.APP, override=True)
    container = make_async_container(
        DatabaseProvider(pool_size=3),
        SecurityProvider(),
        StorageProvider(),
        MessagingProvider(),
        ApiProvider(),
        auth,
    )
    try:
        app = create_app(container)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.patch(f"/api/v1/documents/{uuid4()}", json={"title": "new"})
    finally:
        await container.close()
    assert response.status_code == 428
