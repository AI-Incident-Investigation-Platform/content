from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import PermissionDeniedError

from src.api.exc.content import Missing
from src.api.files.service import FilesService
from src.core.db.models import File
from src.core.messaging.service import ContentEvents
from src.core.s3.keys import export_key


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-015")
async def test_export_is_private_even_without_attachment_or_target() -> None:
    project, file_id = uuid4(), uuid4()
    owner, other = Principal(uuid4(), uuid4()), Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    access.allow(project, other.user_id, "project.read", "report.read", "document.write")
    access.allow(project, owner.user_id, "project.read", "document.write")
    file = File(
        id=file_id,
        project_id=project,
        key=export_key(project, file_id),
        uploaded_by=owner.user_id,
        status="ready",
    )
    uow = Mock()
    uow.files.get_file = AsyncMock(return_value=file)
    uow.rollback = AsyncMock()
    storage = Mock()
    storage.download_url = AsyncMock(return_value=("signed", datetime.now(UTC)))
    checker = Mock()
    checker.require = AsyncMock(wraps=access.require)
    service = FilesService(uow, checker, storage, Mock())
    with pytest.raises(Missing):
        await service.file_link(other, file_id)
    with pytest.raises(Missing):
        await service.delete_file(other, file_id)
    with pytest.raises(PermissionDeniedError):
        await service.file_link(owner, file_id)
    with pytest.raises(PermissionDeniedError):
        await service.delete_file(owner, file_id)
    storage.download_url.assert_not_awaited()
    access.allow(project, owner.user_id, "report.read", "document.write")
    with pytest.raises(Missing):
        await service.attachment(owner, "document", uuid4(), file_id, Mock())
    assert (await service.file_link(owner, file_id)).url == "signed"
    file.status = "pending"
    with pytest.raises(Missing):
        await service.complete_upload(owner, file_id, Mock())
    with pytest.raises(Missing):
        await service.delete_file(owner, file_id)


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-017")
@pytest.mark.parametrize("kind", ["document.created", "document.changed", "document.deleted"])
async def test_documents_only_publish_to_project_live(kind: str) -> None:
    project, actor, document = uuid4(), uuid4(), uuid4()
    uow = Mock(enqueue=AsyncMock())
    await ContentEvents(uow).publish(kind, project, actor, {}, document, 2)
    uow.enqueue.assert_awaited_once()
    message, destination = uow.enqueue.await_args.args
    assert message.type == kind and message.aggregate_id == document
    assert message.aggregate_version == 2 and message.actor.id == str(actor)
    assert destination.exchange == "content.live"
    assert destination.routing_key == f"project.{project}"
