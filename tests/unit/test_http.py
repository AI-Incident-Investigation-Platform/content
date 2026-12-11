from uuid import uuid4

import httpx
import pytest
from aiip_kit.access.model import Principal
from dishka import Provider, Scope, make_async_container

from src.core.di.database import DatabaseProvider
from src.core.di.messaging import MessagingProvider
from src.core.di.security import SecurityProvider
from src.core.di.services import ApiProvider
from src.core.di.storage import StorageProvider
from src.core.user_auth import JwtUserAuthenticator
from src.main import create_app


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
