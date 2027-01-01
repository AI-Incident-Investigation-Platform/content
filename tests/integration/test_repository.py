import asyncio
import json
import os
from contextlib import AsyncExitStack
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from aiip_kit.access.checker import DragonflyAccessChecker, FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.messaging.message import MessageV1
from dishka import Provider, Scope, make_async_container
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.core.db.models import Base, Document, DocumentLink, DocumentVersion, outbox
from src.core.db.uow import UnitOfWork
from src.core.di.database import DatabaseProvider
from src.core.di.services import ApiProvider
from src.core.messaging.service import ContentEvents
from src.core.storage import ObjectStorage
from src.core.targets.client import TargetClient
from src.core.user_auth import JwtUserAuthenticator
from src.main import create_app
from src.worker.cleanup.service import CleanupService


def database_url() -> str:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if dsn is None:
        pytest.skip("set CONTENT_TEST_DATABASE_URL to a dedicated content_test database")
    if not dsn.split("?")[0].endswith("/content_test"):
        pytest.fail("CONTENT_TEST_DATABASE_URL must name content_test")

    return dsn


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-001")
async def test_document_version_and_quota_in_postgres() -> None:
    engine = create_async_engine(database_url())
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                async with AsyncSession(bind=connection, expire_on_commit=False) as session:
                    uow = UnitOfWork(session)
                    project, actor = uuid4(), uuid4()
                    doc = await uow.documents.create_document(
                        project, actor, "note", "first", "body", []
                    )
                    assert await uow.documents.patch_document(doc, 1, actor, "second", None)
                    assert not await uow.documents.patch_document(doc, 1, actor, "stale", None)
                    version = await uow.documents.get_version(doc.id, 2)
                    assert version is not None
                    assert (version.title, version.body) == ("second", "body")
                    editor = uuid4()
                    assert await uow.documents.patch_document(doc, 2, editor, None, "")
                    assert (doc.current_version, doc.title, doc.updated_by) == (3, "second", editor)
                    assert await uow.documents.current_document(doc.id) == (doc, "")
                    assert version.body == "body"
                    for outside in (2**64, -(2**64)):
                        assert not await uow.documents.patch_document(
                            doc, outside, actor, "x", None
                        )
                        assert await uow.documents.get_version(doc.id, outside) is None
                    assert not await uow.quotas.reserve(project, actor, 10, 10, 9)
                    assert await uow.quotas.reserve(project, actor, 10, 10, 10)
                    assert not await uow.quotas.reserve(project, actor, 1, 10, 10)
                    service = uuid4()
                    assert await uow.documents.add_link(doc.id, "incident", service)
                    assert not await uow.documents.references_service(project, service)
                    assert await uow.documents.add_link(doc.id, "service", service)
                    assert await uow.documents.references_service(project, service)
                    assert not await uow.documents.references_service(uuid4(), service)
                    loaded: list[object] = []
                    event.listen(
                        session.sync_session,
                        "loaded_as_persistent",
                        lambda _, item: loaded.append(item),
                    )
                    history = await uow.documents.list_versions(doc.id)
                    assert [(v.version, v.body) for v in history] == [
                        (3, ""),
                        (2, "body"),
                        (1, "body"),
                    ]
                    links = await uow.documents.list_links(doc.id)
                    assert {link.target_type for link in links} == {"service", "incident"}
                    assert not any(isinstance(x, DocumentVersion | DocumentLink) for x in loaded)
                    await uow.documents.delete_document(doc, actor)
                    await session.flush()
                    assert not await uow.documents.references_service(project, service)
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-023")
@pytest.mark.parametrize("create", [True, False], ids=["post", "put"])
@pytest.mark.parametrize("deleting", [False, True], ids=["check-references", "project.deleting"])
async def test_service_link_race(
    monkeypatch: pytest.MonkeyPatch, create: bool, deleting: bool
) -> None:
    project = uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "document.write", "project.manage")
    # Три параметра на ссылку: один общий VALUES превысил бы предел asyncpg.
    ids = [uuid4() for _ in range(32767 // 3 + 1 if create and not deleting else 1)]
    service = ids[-1]
    path = f"/api/v1/projects/{project}/documents"
    check_path = f"/internal/v1/projects/{project}/catalog/check-references"
    check_data = {"kind": "service", "id": str(service)}
    validated: list[UUID] = []

    def validate(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/internal/v1/projects/{project}/catalog/validate"
        batch = json.loads(request.content)["ids"]
        assert 1 <= len(batch) <= 100
        validated.extend(map(UUID, batch))
        return httpx.Response(204)

    async with AsyncExitStack() as stack:
        engine = create_async_engine(database_url())
        stack.push_async_callback(engine.dispose)
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        http = await stack.enter_async_context(
            httpx.AsyncClient(transport=httpx.MockTransport(validate))
        )
        resources = Provider(scope=Scope.APP)
        resources.from_context(AsyncEngine, override=True)
        resources.provide(ContentEvents, scope=Scope.REQUEST)
        context = {
            httpx.AsyncClient: http,
            JwtUserAuthenticator: Mock(authenticate=AsyncMock(return_value=principal)),
            DragonflyAccessChecker: access,
            ObjectStorage: Mock(),
        }
        for key in context:
            resources.from_context(key)
        container = make_async_container(
            DatabaseProvider(pool_size=2),
            ApiProvider(),
            resources,
            context={AsyncEngine: engine, **context},
        )
        stack.push_async_callback(container.close)
        client = await stack.enter_async_context(
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=create_app(container)),
                base_url="http://test",
                headers={"Authorization": "Bearer user"},
            )
        )
        if not create:
            async with AsyncSession(engine) as session, session.begin():
                doc = await UnitOfWork(session).documents.create_document(
                    project, principal.user_id, "note", "first", "", []
                )
                document_id = doc.id

        async def write() -> httpx.Response:
            if not create:
                return await client.put(f"/api/v1/documents/{document_id}/links/service/{service}")
            links = [{"target_type": "service", "target_id": str(key)} for key in ids]
            return await client.post(
                path, json={"kind": "note", "title": "test", "body": "", "links": links}
            )

        require_services = TargetClient.require_services

        async def lose_response(response: httpx.Response) -> None:
            assert response.status_code == 200
            await response.aread()
            assert response.json() == {"referenced": False}
            raise httpx.ReadTimeout("check-references", request=response.request)

        async def interrupt(targets: TargetClient, project_id: UUID, batch: list[UUID]) -> None:
            await require_services(targets, project_id, batch)
            if batch[-1] != service:
                return
            assert validated == ids
            if deleting:
                message = MessageV1.event(
                    "project.deleting",
                    "projects",
                    {"project_id": str(project), "lifecycle_version": 2},
                    project_id=project,
                    lifecycle_version=2,
                )
                async with container() as scope:
                    cleanup = await scope.get(CleanupService)
                    await cleanup.project_deleting(message)
            else:
                # Ответ потерян после commit. Повтор проверки придёт уже после записи.
                client.event_hooks["response"].append(lose_response)
                try:
                    with pytest.raises(httpx.ReadTimeout):
                        await client.post(check_path, json=check_data)
                finally:
                    client.event_hooks["response"].remove(lose_response)

        with monkeypatch.context() as patch:
            patch.setattr(TargetClient, "require_services", interrupt)
            async with asyncio.timeout(30):
                response = await write()
        assert response.status_code == (404 if deleting else 503)
        assert validated == ids
        async with AsyncSession(engine) as session:
            versions = select(Document.current_version).where(Document.project_id == project)
            assert (await session.scalars(versions)).all() == ([] if create else [1])
            assert not await UnitOfWork(session).documents.references_service(project, service)
            events = select(outbox).where(outbox.c.body["project_id"].astext == str(project))
            assert (await session.execute(events)).first() is None
        if deleting:
            return
        assert response.json()["error"]["code"] == "dependency_unavailable"
        validated.clear()
        retry = await write()
        assert retry.status_code == (201 if create else 204)
        assert validated == ids
        if create:
            assert {link["target_id"] for link in retry.json()["links"]} == set(map(str, ids))
        repeated = await client.post(check_path, json=check_data)
        assert repeated.status_code == 200
        assert repeated.json() == {"referenced": True}
