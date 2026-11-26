import asyncio
import os
from typing import cast
from uuid import UUID, uuid4

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from botocore.exceptions import BotoCoreError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.service import ContentService
from src.core.db.models import Export, File, Quota
from src.core.db.repository import Repository
from src.core.storage import ObjectStorage
from src.pdf_worker import PdfWorker


class Access:
    async def require(self, principal: Principal, project_id: UUID, permission: str) -> None:
        pass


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
            doc = await Repository(session).create_document(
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
        async with httpx.AsyncClient() as http:
            worker = PdfWorker(
                sessions,
                storage,
                http,
                cast(AuthServiceTokenProvider, None),
                "http://unused",
            )
            message = MessageV1.command("pdf.render", "content", {"export_id": str(export_id)})
            await asyncio.gather(worker.handle(message, 1), worker.handle(message, 1))
        assert len(set(object_keys)) == 2
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "ready"
            files = (await session.scalars(select(File).where(File.project_id == project_id))).all()
            assert {file.status for file in files} == {"ready", "deleting_pending"}
            assert next(file.id for file in files if file.status == "ready") == export.file_id
        assert await ContentService(sessions, Access(), storage).clean_pending() == 1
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
            repo = Repository(session)
            assert await repo.reserve(project_id, user_id, 10, 100, 100)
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
        service = ContentService(sessions, Access(), storage)  # type: ignore[arg-type]
        result = await service.complete_upload(principal, file_id)
        assert result["status"] == "ready"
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
            repo = Repository(session)
            assert await repo.reserve(project_id, user_id, 10, 100, 100)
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
            await repo.release(file, ready=True)
        storage = Storage(sessions, file_id)
        storage.fail_delete = True
        service = ContentService(sessions, Access(), storage)  # type: ignore[arg-type]
        with pytest.raises(DependencyUnavailableError):
            await service.delete_file(principal, file_id)
        async with sessions() as session:
            pending_deletion = await session.get(File, file_id)
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert pending_deletion is not None and pending_deletion.status == "deleting_ready"
            assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (10, 0)
        storage.fail_delete = False
        assert await service.clean_pending() == 1
        async with sessions() as session:
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert await session.get(File, file_id) is None
            assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (0, 0)
        assert storage.deleted == [key]
    finally:
        await engine.dispose()
