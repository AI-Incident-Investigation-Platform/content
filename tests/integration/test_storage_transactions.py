import asyncio
import os
from datetime import UTC, datetime, timedelta
from threading import Event, get_ident
from typing import cast
from unittest.mock import Mock
from uuid import UUID, uuid4

import httpx
import pytest
from aiip_kit.access.checker import DragonflyAccessChecker, FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, ProjectNotFoundError, TransientError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from botocore.exceptions import BotoCoreError
from dishka import Provider, Scope, make_async_container
from reportlab.platypus import Paragraph
from sqlalchemy import event, func, select
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import QueuePool

from src.api.exc.content import Conflict, Missing
from src.api.exports.dto import ExportCreateData
from src.api.exports.service import ExportsService
from src.api.files.dto import UploadCreateData
from src.api.files.service import FilesService
from src.core.config import cfg
from src.core.db.dto.export import ExportDTO
from src.core.db.models import (
    AuditEvent,
    Export,
    File,
    IdempotencyKey,
    ProjectTombstone,
    Quota,
    inbox,
    outbox,
)
from src.core.db.uow import UnitOfWork
from src.core.di.database import DatabaseProvider
from src.core.di.security import SecurityProvider
from src.core.di.services import PdfProvider
from src.core.messaging.service import ContentEvents
from src.core.storage import ObjectStorage
from src.worker.cleanup.service import CleanupService
from src.worker.pdf.renderer import render_pdf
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


def export_destinations(export_id: UUID, kind: str):
    return select(outbox.c.destination["exchange"].astext).where(
        outbox.c.body["type"].astext == kind,
        outbox.c.body["data"]["export_id"].astext == str(export_id),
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
@pytest.mark.case(id="CNT-IDEM-001")
async def test_pdf_creation_key(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project, key = uuid4(), str(uuid4())
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "report.read")
    body = ExportCreateData("investigation_report", uuid4())
    other = ExportCreateData("investigation_report", uuid4())
    barrier = asyncio.Barrier(2)

    async def create(
        data: ExportCreateData = body,
        *,
        race: bool = False,
        abort: bool = False,
        token: str | None = key,
        actor: Principal = principal,
        scope: UUID = project,
    ) -> ExportDTO:
        async with sessions() as session:
            uow = UnitOfWork(session)
            lock = uow.projects.acquire_project_lock

            async def synchronize(project_id: UUID) -> None:
                await asyncio.wait_for(barrier.wait(), timeout=5)
                await lock(project_id)

            async def fail() -> None:
                await session.flush()
                raise RuntimeError("before commit")

            if race:
                monkeypatch.setattr(uow.projects, "acquire_project_lock", synchronize)
            if abort:
                monkeypatch.setattr(uow, "commit", fail)
            service = ExportsService(uow, cast(DragonflyAccessChecker, access))
            return await service.create_export(actor, scope, data, token)

    try:
        with pytest.raises(RuntimeError, match="before commit"):
            await create(other, abort=True)
        first, second = await asyncio.gather(create(race=True), create(race=True))
        assert first == second
        async with sessions.begin() as session:
            row = await session.get(
                IdempotencyKey, (project, principal.user_id, "export.create", key)
            )
            assert row is not None
            row.expires_at = datetime.now(UTC) - timedelta(days=2)
            item = await session.get(Export, first.id)
            assert item is not None
            item.status = "rendering"
        assert await create() == first
        with pytest.raises(Conflict):
            await create(other)
        async with sessions() as session:
            ids = await session.scalars(select(Export.id).where(Export.project_id == project))
            assert list(ids) == [first.id]
            commands = await session.scalars(export_destinations(first.id, "pdf.render"))
            assert len(commands.all()) == 1
        access.remove(project, principal.user_id)
        with pytest.raises(ProjectNotFoundError):
            await create()
        access.allow(project, principal.user_id, "report.read")
        assert (await create(token=None)).id != first.id
        another_user = Principal(uuid4(), uuid4())
        access.allow(project, another_user.user_id, "report.read")
        assert (await create(actor=another_user)).id != first.id
        another_project = uuid4()
        access.allow(another_project, principal.user_id, "report.read")
        assert (await create(scope=another_project)).id != first.id
        async with sessions.begin() as session:
            session.add(
                ProjectTombstone(
                    project_id=project, lifecycle_version=2, deleting_since=datetime.now(UTC)
                )
            )
        with pytest.raises(Missing):
            await create()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-002")
@pytest.mark.parametrize("initial_status", ["queued", "rendering"])
async def test_concurrent_pdf_deliveries_and_recovery(initial_status: str) -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, export_id = uuid4(), uuid4(), uuid4()
    uploading = asyncio.Event()
    finish = asyncio.Event()
    object_keys: list[str] = []
    deleted: list[str] = []
    document_reads: list[str] = []
    export_locks = 0
    locks_before_put: list[int] = []

    def capture(*args: object) -> None:
        nonlocal export_locks
        query = str(args[2])
        if query.startswith("SELECT") and "exports" in query and "FOR UPDATE" in query:
            export_locks += 1
        if query.startswith("SELECT") and ("documents" in query or "document_versions" in query):
            document_reads.append(query)

    class PdfStorage:
        bucket = "content-test"

        async def delete(self, key: str) -> None:
            assert key in object_keys
            deleted.append(key)

        async def put(self, key: str, data: bytes, content_type: str) -> None:
            nonlocal export_locks
            locks_before_put.append(export_locks)
            export_locks = 0
            assert len(document_reads) == 1
            document_reads.clear()
            assert isinstance(engine.pool, QueuePool) and engine.pool.checkedout() == 0
            assert data.startswith(b"%PDF-")
            object_keys.append(key)
            if len(object_keys) == 1:
                raise BotoCoreError()
            uploading.set()
            await asyncio.wait_for(finish.wait(), timeout=5)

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
                    status=initial_status,
                )
            )
        storage = cast(ObjectStorage, PdfStorage())
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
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

            with pytest.raises(TransientError):
                await handle_delivery()
            task = asyncio.create_task(handle_delivery())
            try:
                await asyncio.wait_for(uploading.wait(), timeout=5)
                with pytest.raises(TransientError):
                    await handle_delivery()
            finally:
                finish.set()
                await task
            await handle_delivery()
        finally:
            await container.close()
        assert len(set(object_keys)) == 2
        # Перечитываем экспорт после commit при очистке старого файла.
        assert locks_before_put == [2, 3]
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "ready"
            routes = await session.scalars(export_destinations(export_id, "export.completed"))
            assert sorted(routes) == ["content.events", "content.live"]
            files = (await session.scalars(select(File).where(File.project_id == project_id))).all()
            assert len(files) == 1
            file = files[0]
            assert file.status == "ready" and file.id == export.file_id
            assert file.key == object_keys[1] and deleted == object_keys[:1]
            for scope, owner in (("project", project_id), ("user", user_id)):
                quota = await session.get(Quota, (project_id, scope, owner))
                assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (
                    file.size,
                    0,
                )
            file_id = file.id
        async with sessions() as session:
            await files_service(UnitOfWork(session), storage).delete_file(
                Principal(user_id, uuid4()), file_id
            )
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "ready" and export.file_id is None
            assert await session.get(File, file_id) is None
            assert deleted == object_keys
            for scope, owner in (("project", project_id), ("user", user_id)):
                quota = await session.get(Quota, (project_id, scope, owner))
                assert quota is not None and (quota.used_bytes, quota.reserved_bytes) == (0, 0)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-025")
async def test_pdf_timeout_stops_active_render(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, user_id, export_id = uuid4(), uuid4(), uuid4()
    loop = asyncio.get_running_loop()
    main_thread = get_ident()
    deadline = asyncio.Timeout(None)
    stopped = asyncio.Event()
    draws = 0
    draw = Paragraph.draw

    def timeout(delay: float | None) -> asyncio.Timeout:
        if delay == cfg.pdf.render_timeout_seconds:
            return deadline
        return asyncio.timeout(delay)

    def render(title: str, body: str, pages: int, stop: Event) -> bytes:
        def expire_on_draw(paragraph: Paragraph) -> None:
            nonlocal draws
            draws += 1
            assert get_ident() != main_thread and not stop.is_set()
            loop.call_soon_threadsafe(deadline.reschedule, 0)
            assert stop.wait(timeout=5)
            draw(paragraph)

        monkeypatch.setattr(Paragraph, "draw", expire_on_draw)
        try:
            return render_pdf(title, body, pages, stop)
        except asyncio.CancelledError:
            loop.call_soon_threadsafe(stopped.set)
            raise

    try:
        async with sessions.begin() as session:
            doc = await UnitOfWork(session).documents.create_document(
                project_id, user_id, "note", "Report", "line\n" * 12, []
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
        storage = Mock(spec=ObjectStorage)
        async with sessions() as session, httpx.AsyncClient() as client:
            worker = PdfService(
                UnitOfWork(session),
                storage,
                client,
                AuthServiceTokenProvider(client, "http://auth.test", "content", "test"),
            )
            # Настоящий wait_for получает срок только на первом draw в рабочем потоке.
            with monkeypatch.context() as patch:
                patch.setattr("asyncio.timeouts.timeout", timeout)
                patch.setattr("src.worker.pdf.service.render_pdf", render)
                async with asyncio.timeout(10):
                    await worker.handle(message)
                    await stopped.wait()
            assert deadline.expired() and draws == 1
            await worker.handle(message)
        storage.put.assert_not_called()
        async with sessions() as session:
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "failed"
            assert export.error == "PDF rendering failed"
            files = select(File.id).where(File.project_id == project_id)
            assert await session.scalar(files) is None
            assert await session.get(Quota, (project_id, "project", project_id)) is None
            accepted = select(inbox.c.handler).where(inbox.c.message_id == message.message_id)
            assert (await session.scalars(accepted)).all() == ["content.pdf_render"]
            routes = await session.scalars(export_destinations(export_id, "export.failed"))
            assert sorted(routes) == ["content.events", "content.live"]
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
            routes = await session.scalars(export_destinations(export_id, "export.failed"))
            assert sorted(routes) == ["content.events", "content.live"]
            assert await session.get(Quota, (project_id, "project", project_id)) is None
        # Повтор последней попытки после падения между commit резерва и PUT.
        interrupted = uuid4()
        file_id = uuid4()
        async with sessions.begin() as session:
            session.add(
                Export(
                    id=interrupted,
                    project_id=project_id,
                    requested_by=user_id,
                    kind="document",
                    target_id=doc.id,
                    status="rendering",
                )
            )
            assert await UnitOfWork(session).quotas.reserve(project_id, user_id, 10, 100, 100)
            session.add(
                File(
                    id=file_id,
                    project_id=project_id,
                    bucket="content-test",
                    key=f"exports/{file_id}",
                    file_name="test.pdf",
                    mime="application/pdf",
                    size=10,
                    sha256="a" * 64,
                    status="pending",
                    uploaded_by=user_id,
                    target_type="export",
                    target_id=interrupted,
                )
            )
        async with sessions() as session, httpx.AsyncClient() as client:
            worker = PdfService(
                UnitOfWork(session),
                cast(ObjectStorage, Storage(sessions, file_id)),
                client,
                AuthServiceTokenProvider(client, "http://auth.test", "content", "test"),
            )
            retry = MessageV1.command("pdf.render", "content", {"export_id": str(interrupted)})
            await worker.handle(retry, last_attempt=True)
            await worker.handle(retry, last_attempt=True)
        async with sessions() as session:
            export = await session.get(Export, interrupted)
            assert export is not None and export.status == "failed"
            routes = await session.scalars(export_destinations(interrupted, "export.failed"))
            assert sorted(routes) == ["content.events", "content.live"]
            pending = await session.get(File, file_id)
            assert pending is not None and pending.status == "deleting_pending"
        async with sessions() as session:
            cleanup = CleanupService(
                UnitOfWork(session), cast(ObjectStorage, Storage(sessions, file_id))
            )
            assert await cleanup.clean_pending() == 1
        async with sessions() as session:
            assert await session.get(File, file_id) is None
            quota = await session.get(Quota, (project_id, "project", project_id))
            assert quota is not None and quota.reserved_bytes == 0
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
                principal, file_id, Mock()
            )
        assert result.status == "ready"
        async with sessions() as session:
            assert (
                await session.scalar(
                    select(AuditEvent.action).where(AuditEvent.resource_id == file_id)
                )
                == "file.ready"
            )
            assert (
                await session.scalar(
                    select(outbox.c.message_id).where(
                        outbox.c.body["data"]["file_id"].astext == str(file_id)
                    )
                )
                is None
            )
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
    key = f"projects/{project_id}/exports/{file_id}.pdf"
    export_id = uuid4()
    try:
        async with sessions() as session, session.begin():
            quotas = UnitOfWork(session).quotas
            assert await quotas.reserve(project_id, user_id, 10, 100, 100)
            file = File(
                id=file_id,
                project_id=project_id,
                bucket="content-test",
                key=key,
                file_name="report.pdf",
                mime="application/pdf",
                size=10,
                sha256="a" * 64,
                status="ready",
                uploaded_by=user_id,
            )
            session.add(file)
            await session.flush()
            session.add(
                Export(
                    id=export_id,
                    project_id=project_id,
                    requested_by=user_id,
                    kind="document",
                    target_id=uuid4(),
                    status="ready",
                    file_id=file_id,
                )
            )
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
            export = await session.get(Export, export_id)
            assert export is not None and export.status == "ready" and export.file_id is None
            assert (
                await session.scalar(
                    select(AuditEvent.action).where(AuditEvent.resource_id == file_id)
                )
                == "file.deleted"
            )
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
    file_id = uuid4()
    key = f"projects/{project_id}/{file_id}"
    objects: list[str] = []

    class CleanupStorage:
        fail = True

        async def project_keys(self, target: UUID) -> list[str]:
            assert cast(QueuePool, engine.pool).checkedout() == 0
            if self.fail:
                raise BotoCoreError()
            removed.append(target)
            return objects.copy()

        async def delete_keys(self, keys: list[str]) -> None:
            assert cast(QueuePool, engine.pool).checkedout() == 0
            assert keys == [key]
            async with sessions() as reader:
                row = await reader.get(File, file_id)
                assert row is not None and row.status == "deleting_pending"
            objects.clear()
            raise BotoCoreError()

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
        async with sessions.begin() as session:
            uow = UnitOfWork(session)
            assert await uow.quotas.reserve(project_id, principal.user_id, 10, 100, 100)
            session.add(
                File(
                    id=file_id,
                    project_id=project_id,
                    bucket="test",
                    key=key,
                    file_name="a.txt",
                    mime="text/plain",
                    size=10,
                    sha256="a" * 64,
                    uploaded_by=principal.user_id,
                    created_at=datetime.now(UTC) - timedelta(days=2),
                )
            )
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            await cleanup.project_deleting(
                deletion.model_copy(
                    update={"data": {**deletion.data, "participants": ["incidents"]}}
                )
            )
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
                    Mock(),
                )
        async with sessions.begin() as session:
            tombstone = await session.get(ProjectTombstone, project_id)
            assert tombstone is not None
            tombstone.deleting_since = datetime.now(UTC) - timedelta(
                seconds=cfg.s3.upload_url_ttl_seconds + 1
            )
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            with pytest.raises(TransientError):
                await cleanup.project_deleting(deletion)
        async with sessions() as session:
            assert await session.scalar(acks) == 0
        storage.fail = False
        async with sessions() as session:
            uow = UnitOfWork(session)
            assert await uow.files.get_file(file_id) is None
            due = await uow.files.pending_expired(datetime.now(UTC), 100)
            assert all(row.id != file_id for row in due)
            await uow.rollback()
            await CleanupService(uow, cast(ObjectStorage, storage)).project_deleting(deletion)
            assert await session.scalar(acks) == 0
        objects.append(key)
        async with sessions() as session:
            cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
            with pytest.raises(TransientError):
                await cleanup.project_deleting(deletion)
            assert await session.scalar(acks) == 0
            for scope, owner in (("project", project_id), ("user", principal.user_id)):
                quota = await session.get(Quota, (project_id, scope, owner))
                assert quota is not None and quota.reserved_bytes == 10
        for _ in range(2):
            async with sessions() as session:
                cleanup = CleanupService(UnitOfWork(session), cast(ObjectStorage, storage))
                await cleanup.project_deleting(deletion)
        assert removed and set(removed) == {project_id}
        async with sessions() as session:
            assert await session.scalar(acks) == 1
            assert await session.get(File, file_id) is None
            assert await session.scalar(select(Quota).where(Quota.project_id == project_id)) is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-024")
@pytest.mark.parametrize("kind", ["incident", "review"])
async def test_attachment_and_cleanup_cost(kind: str) -> None:
    dsn = os.environ.get("CONTENT_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("CONTENT_TEST_DATABASE_URL required")
    assert dsn.split("?")[0].endswith("/content_test")
    engine = create_async_engine(dsn)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project, actor, file_id = uuid4(), uuid4(), uuid4()
    principal = Principal(user_id=actor, session_id=uuid4())
    storage = Storage(sessions, file_id)
    rows: list[int] = []
    updates: list[int] = []

    def capture(connection: object, cursor: DBAPICursor, query: str, *args: object) -> None:
        if query.startswith("SELECT") and "FROM attachments" in query:
            assert query.startswith("SELECT EXISTS") and "count(" not in query.lower()
            rows.append(cursor.rowcount)
        if query.startswith("UPDATE quotas"):
            updates.append(cursor.rowcount)

    try:
        async with sessions.begin() as session:
            uow = UnitOfWork(session)
            other = uuid4()
            for owner, key, size in ((actor, file_id, 10), (other, uuid4(), 17)):
                assert await uow.quotas.reserve(project, owner, size, 100, 100)
                file = File(
                    id=key,
                    project_id=project,
                    bucket=storage.bucket,
                    key=f"projects/{project}/{key}",
                    file_name="test.txt",
                    mime="text/plain",
                    size=size,
                    sha256="a" * 64,
                    status="ready",
                    uploaded_by=owner,
                )
                uow.files.add(file)
                await session.flush()
                await uow.quotas.mark_used(file)
            for _ in range(12):
                await uow.attachments.attach(file_id, "document", uuid4(), actor)
            target = uuid4()
            await uow.attachments.attach(file_id, kind, target, actor)
        event.listen(engine.sync_engine, "after_cursor_execute", capture)
        async with sessions() as session:
            with pytest.raises(Conflict):
                await files_service(UnitOfWork(session), storage).delete_file(principal, file_id)
        assert not storage.deleted
        async with sessions.begin() as session:
            await UnitOfWork(session).attachments.detach(file_id, kind, target)
        async with sessions() as session:
            await files_service(UnitOfWork(session), storage).delete_file(principal, file_id)
        assert rows == [1, 1]
        assert updates == [2]
        assert storage.deleted == [f"projects/{project}/{file_id}"]
        async with sessions() as session:
            assert await session.get(File, file_id) is None
            quotas = await session.scalars(select(Quota).where(Quota.project_id == project))
            assert {(q.scope, q.owner_id): (q.used_bytes, q.reserved_bytes) for q in quotas} == {
                ("project", project): (17, 0),
                ("user", actor): (0, 0),
                ("user", other): (17, 0),
            }
    finally:
        await engine.dispose()
