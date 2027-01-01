import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import httpx
import pytest
from aiip_kit.access.checker import DragonflyAccessChecker, FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError, PermissionDeniedError
from asyncpg.exceptions import DivisionByZeroError, LockNotAvailableError
from dishka import Provider, Scope, make_async_container
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.api.exc.content import Missing
from src.api.files.dto import UploadCreateData, UploadTargetData
from src.api.files.service import FilesService
from src.core.db.models import Document, File
from src.core.db.uow import UnitOfWork
from src.core.di.services import ApiProvider
from src.core.messaging.service import ContentEvents
from src.core.observability import REQUESTS
from src.core.storage import ObjectStorage
from src.core.targets.client import TargetClient, TargetMissing
from src.core.user_auth import JwtUserAuthenticator
from src.main import create_app


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-018")
async def test_links_and_service_filter_with_user_credentials() -> None:
    project, service, document, incident = uuid4(), uuid4(), uuid4(), uuid4()
    principal = Principal(uuid4(), uuid4())
    auth = Mock(authenticate=AsyncMock(return_value=principal))
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "project.read", "document.write")
    uow = AsyncMock()
    uow.documents.project_id.return_value = project
    now = datetime.now(UTC)
    uow.documents.list_documents.return_value = [
        Document(
            id=document,
            project_id=project,
            kind="note",
            title="Linked",
            current_version=1,
            updated_by=principal.user_id,
            created_by=principal.user_id,
            created_at=now,
            updated_at=now,
        )
    ]
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == f"/internal/v1/projects/{project}/catalog/validate":
            assert request.method == "POST"
            assert json.loads(request.content) == {"kind": "service", "ids": [str(service)]}
            assert request.headers["authorization"] == "Bearer browser"
            assert "cookie" not in request.headers
            return httpx.Response(404)
        uow.rollback.assert_awaited_once()
        assert request.url.path == f"/api/v1/incidents/{incident}"
        assert request.headers["cookie"] == "access_token=internal"
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        resources = Provider(scope=Scope.APP)
        context = {
            httpx.AsyncClient: http,
            JwtUserAuthenticator: auth,
            DragonflyAccessChecker: access,
            UnitOfWork: uow,
            ObjectStorage: Mock(),
            ContentEvents: Mock(),
        }
        for key in context:
            resources.from_context(key)
        container = make_async_container(ApiProvider(), resources, context=context)
        try:
            app = create_app(container)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                path = f"/api/v1/projects/{project}/documents"
                link = {"target_type": "service", "target_id": str(service)}
                response = await client.post(
                    path,
                    headers={"Origin": "http://localhost", "Cookie": "access_token=browser"},
                    json={"kind": "note", "title": "test", "body": "", "links": [link]},
                )
                assert response.status_code == 404
                auth.authenticate.assert_awaited_once_with("Bearer browser")
                headers = {"Authorization": "Bearer internal", "Cookie": "access_token=other"}
                response = await client.put(
                    f"/api/v1/documents/{document}/links/incident/{incident}", headers=headers
                )
                assert response.status_code == 404
                response = await client.get(path, params=link, headers=headers)
                assert response.status_code == 200
                assert response.json()["items"][0]["id"] == str(document)
                assert response.json()["next_cursor"] is None
                uow.documents.list_documents.assert_awaited_once_with(
                    project, None, "service", service, None
                )
                assert len(calls) == 2
                uow.projects.lock_project.assert_not_awaited()
                uow.documents.add_link.assert_not_awaited()
                uow.commit.assert_awaited_once()
                uow.catalog_guards.unchanged.assert_not_awaited()
        finally:
            await container.close()


@asynccontextmanager
async def catalog_client(
    principal: Principal, access: FakeAccessChecker, uow: AsyncMock, respond: Mock
) -> AsyncIterator[httpx.AsyncClient]:
    async def authenticate(authorization: str | None) -> Principal:
        if authorization != "Bearer user":
            raise NotAuthenticatedError
        return principal

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        resources = Provider(scope=Scope.APP)
        context = {
            httpx.AsyncClient: http,
            JwtUserAuthenticator: Mock(authenticate=authenticate),
            DragonflyAccessChecker: access,
            UnitOfWork: uow,
            ObjectStorage: Mock(),
            ContentEvents: AsyncMock(),
        }
        for key in context:
            resources.from_context(key)
        container = make_async_container(ApiProvider(), resources, context=context)
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=create_app(container)), base_url="http://test"
            ) as client:
                yield client
        finally:
            await container.close()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-IDEM-002")
async def test_export_header_conflict() -> None:
    project, key = uuid4(), str(uuid4())
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "report.read")
    uow = AsyncMock()
    uow.projects.lock_project.return_value = None
    uow.exports.creation_key.return_value = Mock(request_hash="different")
    path = f"/api/v1/projects/{project}/exports"
    body = {"kind": "document", "target_id": str(uuid4()), "format": "pdf"}
    async with catalog_client(principal, access, uow, Mock()) as client:
        for value in ("x" * 15, "x" * 129, key):
            headers = {"Authorization": "Bearer user", "Idempotency-Key": value}
            response = await client.post(path, headers=headers, json=body)
            assert response.status_code == (409 if value == key else 422)
    uow.exports.creation_key.assert_awaited_once_with(project, principal.user_id, key)
    uow.enqueue.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-OPS-002")
@pytest.mark.parametrize(
    ("failure", "status", "code"),
    [
        (PoolTimeout("diagnostic"), 503, "dependency_unavailable"),
        (SQLAlchemyError("diagnostic"), 500, "internal_error"),
        (DBAPIError("INSERT", None, LockNotAvailableError()), 503, "dependency_unavailable"),
        (DBAPIError("SELECT", None, DivisionByZeroError()), 500, "internal_error"),
        (DBAPIError(None, None, LockNotAvailableError()), 500, "internal_error"),
        (
            DBAPIError("INSERT", None, LockNotAvailableError(), connection_invalidated=True),
            500,
            "internal_error",
        ),
        (DBAPIError("LOCK TABLE t NOWAIT", None, LockNotAvailableError()), 500, "internal_error"),
    ],
)
async def test_export_database_error(failure: SQLAlchemyError, status: int, code: str) -> None:
    project = uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "report.read")
    uow = AsyncMock()
    uow.projects.lock_project.side_effect = failure

    def count() -> float:
        return sum(
            sample.value
            for metric in REQUESTS.collect()
            for sample in metric.samples
            if sample.name == "content_http_requests_total"
            and sample.labels["method"] == "POST"
            and sample.labels["route"].endswith("/projects/{project_id}/exports")
            and sample.labels["status"] == str(status)
        )

    before = count()
    async with catalog_client(principal, access, uow, Mock()) as client:
        response = await client.post(
            f"/api/v1/projects/{project}/exports",
            headers={"Authorization": "Bearer user"},
            json={"kind": "document", "target_id": str(uuid4()), "format": "pdf"},
        )
    assert response.status_code == status
    assert response.json()["error"]["code"] == code
    assert "diagnostic" not in response.text
    assert count() == before + 1
    uow.commit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-021")
@pytest.mark.parametrize("create", [True, False])
@pytest.mark.parametrize("unchanged", [True, False])
async def test_service_link_guard(create: bool, unchanged: bool) -> None:
    project, document = uuid4(), uuid4()
    ids = [uuid4() for _ in range(201)] if create else [uuid4()]
    snapshot = {key: uuid4() for key in ids}
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "document.write")
    uow = AsyncMock()
    uow.catalog_guards.snapshot.return_value = snapshot
    uow.catalog_guards.unchanged.return_value = unchanged
    uow.projects.lock_project.return_value = None
    uow.documents.project_id.return_value = project
    now = datetime.now(UTC)
    doc = Document(
        id=document,
        project_id=project,
        kind="note",
        title="test",
        current_version=1,
        created_by=principal.user_id,
        updated_by=principal.user_id,
        created_at=now,
        updated_at=now,
    )
    uow.documents.create_document.return_value = doc
    uow.documents.get_document.return_value = doc
    uow.documents.list_links.return_value = []

    def validate(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == f"/internal/v1/projects/{project}/catalog/validate"
        assert request.headers["authorization"] == "Bearer user"
        start = (respond.call_count - 1) * 100
        batch = ids[start : start + 100]
        assert json.loads(request.content) == {"kind": "service", "ids": list(map(str, batch))}
        assert uow.mock_calls[-2:] == [
            call.catalog_guards.snapshot(project, "service", ids),
            call.commit(),
        ]
        return httpx.Response(204)

    respond = Mock(side_effect=validate)
    headers = {"Authorization": "Bearer user"}
    async with catalog_client(principal, access, uow, respond) as client:
        if create:
            links = [{"target_type": "service", "target_id": str(key)} for key in ids]
            response = await client.post(
                f"/api/v1/projects/{project}/documents",
                headers=headers,
                json={"kind": "note", "title": "test", "body": "", "links": [*links, links[0]]},
            )
        else:
            response = await client.put(
                f"/api/v1/documents/{document}/links/service/{ids[0]}", headers=headers
            )
    assert respond.call_count == (3 if create else 1)
    uow.catalog_guards.unchanged.assert_awaited_once_with(project, "service", snapshot)
    if unchanged:
        assert response.status_code == (201 if create else 204)
        assert uow.commit.await_count == 2
        if create:
            uow.documents.create_document.assert_awaited_once()
        else:
            uow.documents.add_link.assert_awaited_once_with(document, "service", ids[0])
    else:
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "dependency_unavailable"
        uow.commit.assert_awaited_once()
        uow.documents.create_document.assert_not_awaited()
        uow.documents.add_link.assert_not_awaited()
        uow.documents.patch_document.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-021")
@pytest.mark.parametrize("status", [200, 307, 401, 403, 500])
async def test_service_validation_fails_closed(status: int) -> None:
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(status))
    ) as http:
        with pytest.raises(DependencyUnavailableError):
            await TargetClient(http, "user").require_services(uuid4(), [uuid4()])


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-022")
@pytest.mark.parametrize("referenced", [True, False])
async def test_check_references(referenced: bool) -> None:
    project, service = uuid4(), uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "project.read")
    uow = AsyncMock()
    uow.documents.references_service.return_value = referenced
    path = f"/internal/v1/projects/{project}/catalog/check-references"
    data = {"kind": "service", "id": str(service)}
    headers = {"Authorization": "Bearer user"}
    respond = Mock()
    async with catalog_client(principal, access, uow, respond) as client:
        cookie = {"Cookie": "access_token=user", "Origin": "http://localhost"}
        assert (await client.post(path, headers=cookie, json=data)).status_code == 401
        assert (await client.post(path, headers=headers, json=data)).status_code == 403
        access.allow(project, principal.user_id, "project.manage")
        invalid = await client.post(path, headers=headers, json={**data, "kind": "incident"})
        assert invalid.status_code == 422
        assert not uow.mock_calls
        response = await client.post(path, headers=headers, json=data)
    assert response.status_code == 200
    assert response.json() == {"referenced": referenced}
    assert uow.mock_calls == [
        call.catalog_guards.advance(project, "service", service),
        call.documents.references_service(project, service),
        call.commit(),
    ]
    respond.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-019")
@pytest.mark.parametrize(
    ("status", "error"),
    [
        (204, None),
        (401, NotAuthenticatedError),
        (403, PermissionDeniedError),
        (404, TargetMissing),
        (200, DependencyUnavailableError),
        (503, DependencyUnavailableError),
    ],
)
async def test_review_lookup(status: int, error: type[Exception] | None) -> None:
    project, review = uuid4(), uuid4()
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert request.headers["authorization"] == "Bearer verified"
        assert "cookie" not in request.headers
        return httpx.Response(status)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = TargetClient(http, "verified")
        if error is None:
            await client.require(project, "review", review)
        else:
            with pytest.raises(error):
                await client.require(project, "review", review)
    assert calls == [("GET", f"/internal/v1/projects/{project}/reviews/{review}")]


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-020")
@pytest.mark.parametrize("kind", ["document", "incident", "review"])
@pytest.mark.parametrize("operation", ["upload", "complete", "attach"])
async def test_reject_invalid_attachment(kind: str, operation: str) -> None:
    project, target, file_id = uuid4(), uuid4(), uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "document.write", "incident.manage", "review.write")
    uow, storage = AsyncMock(), AsyncMock()
    uow.projects.lock_project.return_value = None
    uow.documents.get_document.return_value = Mock(project_id=uuid4())
    uow.files.get_file.return_value = File(
        id=file_id,
        key="upload",
        project_id=project,
        uploaded_by=principal.user_id,
        status="ready" if operation == "attach" else "pending",
        target_type=kind,
        target_id=target,
    )
    service = FilesService(uow, Mock(require=AsyncMock(wraps=access.require)), storage, Mock())
    targets = AsyncMock()
    targets.require.side_effect = TargetMissing
    data = UploadCreateData(
        project, "a.txt", "text/plain", 5, "a" * 64, UploadTargetData(kind, target)
    )
    with pytest.raises(Missing if kind == "document" else TargetMissing):
        if operation == "upload":
            await service.create_upload(principal, data, targets)
        elif operation == "complete":
            await service.complete_upload(principal, file_id, targets)
        else:
            await service.attachment(principal, kind, target, file_id, targets)
    if kind == "document":
        uow.documents.get_document.assert_awaited_once_with(target, lock=True)
    else:
        targets.require.assert_awaited_once_with(project, kind, target)
        uow.projects.lock_project.assert_not_awaited()
    uow.attachments.attach.assert_not_awaited()
    uow.quotas.reserve.assert_not_awaited()
    uow.quotas.mark_used.assert_not_awaited()
    uow.commit.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-020")
@pytest.mark.parametrize("kind", ["incident", "review"])
async def test_complete_rechecks_permission_before_target_lookup(kind: str) -> None:
    project, file_id = uuid4(), uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "document.write")
    uow, storage, targets = AsyncMock(), AsyncMock(), AsyncMock()
    uow.files.get_file.return_value = File(
        id=file_id,
        key="upload",
        project_id=project,
        uploaded_by=principal.user_id,
        status="pending",
        target_type=kind,
        target_id=uuid4(),
    )
    service = FilesService(uow, Mock(require=AsyncMock(wraps=access.require)), storage, Mock())
    with pytest.raises(PermissionDeniedError):
        await service.complete_upload(principal, file_id, targets)
    targets.require.assert_not_awaited()
    storage.verify.assert_not_awaited()
    uow.commit.assert_not_awaited()
