import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import pytest
from aiip_kit.errors import TransientError
from aiip_kit.messaging.message import MessageV1

from src.core.db.models import Export, ProjectTombstone
from src.core.s3.keys import export_key, upload_key
from src.core.storage import ObjectStorage
from src.worker.cleanup.service import CleanupService
from src.worker.pdf.service import PdfService


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-026")
@pytest.mark.parametrize("key_for", [export_key, upload_key])
async def test_late_put_and_restart(key_for) -> None:
    project = uuid4()
    key = key_for(project, uuid4())
    message = MessageV1.event(
        "project.deleting",
        "projects",
        {"project_id": str(project), "lifecycle_version": 2, "participants": ["content"]},
        project_id=project,
        lifecycle_version=2,
    )
    pending = {key}
    objects: set[str] = set()
    reserved = asyncio.Event()
    resume = asyncio.Event()

    async def writer() -> None:
        reserved.set()
        await resume.wait()
        objects.add(key)  # Процесс оборвался до компенсации и обновления File.

    storage = ObjectStorage.__new__(ObjectStorage)
    storage.bucket = "test"
    storage.client = Mock()
    storage.client.list_objects_v2.side_effect = lambda **_: {
        "Contents": [{"Key": k} for k in objects]
    }
    uow = AsyncMock()
    uow.projects.lock_project.return_value = ProjectTombstone(
        project_id=project,
        lifecycle_version=2,
        deleting_since=datetime.now(UTC) - timedelta(days=2),
    )
    uow.projects.has_pending.side_effect = lambda _: bool(pending)
    uow.projects.mark_listed.side_effect = lambda _, keys: pending.difference_update(keys)

    def delete(**kwargs):
        assert not pending
        objects.difference_update(obj["Key"] for obj in kwargs["Delete"]["Objects"])
        return {"Errors": [{"Code": "InternalError"}]}

    storage.client.delete_objects.side_effect = delete
    task = asyncio.create_task(writer())
    await reserved.wait()
    try:
        await CleanupService(uow, storage).project_deleting(message)
        uow.enqueue.assert_not_awaited()
        uow.projects.delete_project.assert_not_awaited()
        uow.accept_message.assert_not_awaited()
    finally:
        resume.set()
        await task
    with pytest.raises(TransientError):
        await CleanupService(uow, storage).project_deleting(message)
    assert not pending and not objects
    uow.enqueue.assert_not_awaited()
    await CleanupService(uow, storage).project_deleting(message)
    uow.projects.delete_project.assert_awaited_once_with(project)
    assert uow.enqueue.await_args.args[0].type == "cleanup.completed"
    assert storage.client.delete_objects.call_count == 1


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-027")
async def test_empty_list_before_another_replica_marks_put() -> None:
    project = uuid4()
    message = MessageV1.event(
        "project.deleting",
        "projects",
        {"project_id": str(project), "lifecycle_version": 2},
        project_id=project,
        lifecycle_version=2,
    )
    listed = asyncio.Event()
    marked = asyncio.Event()
    deleted = asyncio.Event()
    pending = {upload_key(project, uuid4())}

    async def empty(_):
        listed.set()
        await marked.wait()
        return []

    async def remove(keys):
        assert not pending
        marked.set()
        await deleted.wait()

    slow, fast = AsyncMock(), AsyncMock()
    slow.project_keys.side_effect = empty
    fast.project_keys.side_effect = [list(pending), []]
    fast.delete_keys.side_effect = remove
    first, second = AsyncMock(), AsyncMock()
    for uow in (first, second):
        uow.projects.lock_project.return_value = ProjectTombstone(
            project_id=project,
            lifecycle_version=2,
            deleting_since=datetime.now(UTC) - timedelta(days=2),
        )
        uow.projects.has_pending.side_effect = lambda _: bool(pending)
        uow.projects.mark_listed.side_effect = lambda _, keys: pending.difference_update(keys)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        old = tasks.create_task(CleanupService(first, slow).project_deleting(message))
        await listed.wait()
        tasks.create_task(CleanupService(second, fast).project_deleting(message))
        await old
        first.enqueue.assert_not_awaited()
        second.enqueue.assert_not_awaited()
        deleted.set()
    second.enqueue.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-028")
async def test_pdf_put_finishes_after_tombstone() -> None:
    project = uuid4()
    item = Export(
        id=uuid4(),
        project_id=project,
        requested_by=uuid4(),
        target_id=uuid4(),
        kind="document",
        status="queued",
    )
    message = MessageV1.command("pdf.render", "content", {"export_id": str(item.id)})
    uow = AsyncMock()
    uow.files.add = Mock()
    uow.exports.get_export.return_value = item
    uow.files.pdf_attempt.return_value = None
    uow.quotas.reserve.return_value = True
    uow.documents.current_document.return_value = (Mock(title="Title", project_id=project), "body")
    uow.projects.lock_project.return_value = None
    storage = AsyncMock(bucket="test")
    uow.attach_mock(storage, "storage")
    entered = asyncio.Event()
    resume = asyncio.Event()

    async def put(key, data, mime):
        entered.set()
        await resume.wait()

    storage.put.side_effect = put
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(PdfService(uow, storage, Mock(), Mock()).handle(message))
        task.add_done_callback(lambda _: entered.set())
        await entered.wait()
        assert not task.done(), ",".join(c[0] for c in uow.mock_calls)
        assert uow.mock_calls[-2] == call.commit()
        uow.projects.lock_project.return_value = ProjectTombstone(project_id=project)
        resume.set()
    key = uow.files.add.call_args.args[0].key
    storage.delete.assert_awaited_once_with(key)
    uow.projects.mark_listed.assert_awaited_once_with(project, [key])
    assert uow.mock_calls[-2:] == [call.commit(), call.storage.delete(key)]
    uow.quotas.mark_used.assert_not_awaited()
    uow.quotas.release.assert_not_awaited()
    uow.enqueue.assert_not_awaited()
