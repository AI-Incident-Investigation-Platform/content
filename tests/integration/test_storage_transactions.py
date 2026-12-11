import asyncio
import os
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import UUID, uuid4

import httpx
import pytest
from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from botocore.exceptions import BotoCoreError
from dishka import Provider, Scope, make_async_container
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from src.api.exc.content import Missing
from src.api.files.dto import UploadCreateData
from src.api.files.service import FilesService
from src.core.config import cfg
from src.core.db.models import Export, File, ProjectTombstone, Quota, outbox
from src.core.db.uow import UnitOfWork
from src.core.di.database import DatabaseProvider
from src.core.di.security import SecurityProvider
from src.core.di.services import PdfProvider
from src.core.messaging.service import ContentEvents
from src.core.storage import UPLOAD_URL_TTL_SECONDS, ObjectStorage
from src.worker.cleanup.service import CleanupService
from src.worker.pdf.service import PdfService


class Access:
    async def require(self, principal: Principal, project_id: UUID, permission: str) -> None:
        pass


def files_service(uow: UnitOfWork, storage: object) -> FilesService:
    return FilesService(
        uow,
        cast(DragonflyAccessChecker, Access()),
        cast(ObjectStorage, storage),
        ContentEvents(uow),
    )


class Storage:
    bucket = "content-test"

    def __init__(self, sessions: async_sessionmaker, file_id: UUID) -> None:
        self.sessions = sessions
        self.file_id = file_id
        self.fail_delete = False
        self.deleted: list[str] = []

    async def _assert_file_not_locked(self) -> None:
        async with self.sessions() as session, session.begin():
            await session.scalar(
                select(File).where(File.id == self.file_id).with_for_update(nowait=True)
            )

    async def verify(self, key: str, size: int, sha256: str) -> bool:
        await self._assert_file_not_locked()
        return True

    async def delete(self, key: str) -> None:
        await self._assert_file_not_locked()
        if self.fail_delete:
            raise BotoCoreError()
        self.deleted.append(key)


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-002")
async def test_concurrent_pdf_deliveries_use_distinct_objects() -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, export_id = uuid4(), uuid4(), uuid4()
    both_uploading = asyncio.Event()
    object_keys: list[str] = []

    class PdfStorage:
        bucket = "content-test"

        async def delete(self, key: str) -> None:
            assert key in object_keys

        async def put(self, key: str, data: bytes, content_type: str) -> None:
            assert data.startswith(b"%PDF-")
            object_keys.append(key)
            if len(object_keys) == 2:
                both_uploading.set()
            await asyncio.wait_for(both_uploading.wait(), timeout=5)

    try:
        async with sessions.begin() as session:
            doc = await UnitOfWork(session).documents.create_document(
                project_id, user_id, "note", "Report", "Body", []
            )
            session.add(
                Export(
                    id=export_id,
                    project_id=project_id,
                    requested_by=user_id,
                    kind="document",
                    target_id=doc.id,
                    status="queued",
                )
            )
        storage = cast(ObjectStorage, PdfStorage())
        resources = Provider(scope=Scope.APP)
        resources.from_context(AsyncEngine, override=True)
        resources.from_context(ObjectStorage)
        container = make_async_container(
            DatabaseProvider(pool_size=1),
            SecurityProvider(),
            PdfProvider(),
            resources,
            context={AsyncEngine: engine, ObjectStorage: storage},
        )
        try:
            message = MessageV1.command("pdf.render", "content", {"export_id": str(export_id)})

            async def handle_delivery() -> None:
                async with container() as scope:
                    worker = await scope.get(PdfService)
                    await worker.handle(message)

            await asyncio.gather(handle_delivery(), handle_delivery())
        finally:
            await container.close()
        assert len(set(object_keys)) == 2
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "ready"
            files = (await session.scalars(select(File).where(File.project_id == project_id))).all()
            assert {file.status for file in files} == {"ready", "deleting_pending"}
            assert {file.key for file in files} == {
                f"projects/{project_id}/exports/{file.id}.pdf" for file in files
            }
            assert next(file.id for file in files if file.status == "ready") == export.file_id
        async with sessions() as session:
            assert await CleanupService(UnitOfWork(session), storage).clean_pending() == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-013")
async def test_pdf_quota_failure_rolls_back_partial_reservation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    monkeypatch.setattr(cfg.service, "project_quota_bytes", 26214400)
    monkeypatch.setattr(cfg.service, "user_quota_bytes", 1)
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, export_id = uuid4(), uuid4(), uuid4()
    try:
        async with sessions.begin() as session:
            doc = await UnitOfWork(session).documents.create_document(
                project_id, user_id, "note", "Report", "Body", []
            )
            session.add(
                Export(
                    id=export_id,
                    project_id=project_id,
                    requested_by=user_id,
                    kind="document",
                    target_id=doc.id,
                    status="queued",
                )
            )
        message = MessageV1.command("pdf.render", "content", {"export_id": str(export_id)})
        async with sessions() as session, httpx.AsyncClient() as client:
            worker = PdfService(
                UnitOfWork(session),
                cast(ObjectStorage, Storage(sessions, uuid4())),
                client,
                AuthServiceTokenProvider(client, "http://auth.test", "content", "test"),
            )
            await worker.handle(message)
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "failed"
            assert export.error == "quota exceeded"
            assert await session.get(Quota, (project_id, "project", project_id)) is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-003")
async def test_complete_verifies_object_outside_transaction() -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if dsn is None:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, file_id = uuid4(), uuid4(), uuid4()
    principal = Principal(user_id=user_id, session_id=uuid4())
    try:
        async with sessions() as session, session.begin():
            assert await UnitOfWork(session).quotas.reserve(project_id, user_id, 10, 100, 100)
            session.add(
                File(
                    id=file_id,
                    project_id=project_id,
                    bucket="content-test",
                    key=f"projects/{project_id}/{file_id}",
                    file_name="test.txt",
                    mime="text/plain",
                    size=10,
                    sha256="a" * 64,
                    status="pending",
                    uploaded_by=user_id,
                )
            )
        storage = Storage(sessions, file_id)
        async with sessions() as session:
            result = await files_service(UnitOfWork(session), storage).complete_upload(
                principal, file_id
            )
        assert result.status == "ready"
        async with sessions() as session:
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (10, 0)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-004")
async def test_delete_retries_after_s3_failure_without_losing_metadata_or_quota() -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if dsn is None:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, file_id = uuid4(), uuid4(), uuid4()
    principal = Principal(user_id=user_id, session_id=uuid4())
    key = f"projects/{project_id}/{file_id}"
    try:
        async with sessions() as session, session.begin():
            quotas = UnitOfWork(session).quotas
            assert await quotas.reserve(project_id, user_id, 10, 100, 100)
            file = File(
                id=file_id,
                project_id=project_id,
                bucket="content-test",
                key=key,
                file_name="test.txt",
                mime="text/plain",
                size=10,
                sha256="a" * 64,
                status="ready",
                uploaded_by=user_id,
            )
            session.add(file)
            await quotas.mark_used(file)
        storage = Storage(sessions, file_id)
        storage.fail_delete = True
        async with sessions() as session:
            with pytest.raises(DependencyUnavailableError):
                await files_service(UnitOfWork(session), storage).delete_file(principal, file_id)
        async with sessions() as session:
            pending_deletion = await session.get(File, file_id)
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert pending_deletion is not None and pending_deletion.status == "deleting_ready"
            assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (10, 0)
        storage.fail_delete = False
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            assert await cleanup.clean_pending() == 1
        async with sessions() as session:
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert await session.get(File, file_id) is None
            assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (0, 0)
        assert storage.deleted == [key]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-012")
async def test_project_cleanup_waits_for_upload_links_and_acks_only_after_storage_cleanup() -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if dsn is None:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    project_id = uuid4()
    principal = Principal(user_id=uuid4(), session_id=uuid4())
    deletion = MessageV1.event(
        "project.deleting",
        "projects",
        {"project_id": str(project_id), "lifecycle_version": 2},
        project_id=project_id,
        lifecycle_version=2,
    )
    removed: list[UUID] = []

    class CleanupStorage:
        fail = True

        async def delete_project_objects(self, target: UUID) -> None:
            if self.fail:
                raise BotoCoreError()
            removed.append(target)

    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    storage = CleanupStorage()
    acks = (
        select(func.count())
        .select_from(outbox)
        .where(
            outbox.c.body["type"].astext == "cleanup.completed",
            outbox.c.body["project_id"].astext == str(project_id),
        )
    )
    try:
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            with pytest.raises(TransientError):
                await cleanup.project_deleting(deletion)
        async with sessions() as session:
            with pytest.raises(Missing):
                await files_service(UnitOfWork(session), storage).create_upload(
                    principal,
                    UploadCreateData(
                        project_id=project_id,
                        file_name="test.txt",
                        mime="text/plain",
                        size=10,
                        sha256="a" * 64,
                    ),
                )
        async with sessions.begin() as session:
            tombstone = await session.get(ProjectTombstone, project_id)
            assert tombstone is not None
            tombstone.deleting_since = datetime.now(UTC) - timedelta(
                seconds=UPLOAD_URL_TTL_SECONDS + 1
            )
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            with pytest.raises(TransientError):
                await cleanup.project_deleting(deletion)
        async with sessions() as session:
            assert await session.scalar(acks) == 0
        storage.fail = False
        for _ in range(2):
            async with sessions() as session:
                cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
                await cleanup.project_deleting(deletion)
        assert removed and set(removed) == {project_id}
        async with sessions() as session:
            assert await session.scalar(acks) == 1
    finally:
        await engine.dispose()
