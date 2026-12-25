from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import PermissionDeniedError

from src.api.exc.content import Missing
from src.api.files.dto import UploadCreateData, UploadTargetData
from src.api.files.service import FilesService


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-014")
@pytest.mark.parametrize(
    ("target", "permission"), [("incident", "incident.manage"), ("review", "review.write")]
)
async def test_attachment_needs_both_permissions(target: str, permission: str) -> None:
    project = uuid4()
    principal = Principal(uuid4(), uuid4())
    access = FakeAccessChecker()
    uow = Mock()
    uow.projects.lock_project = AsyncMock(return_value=1)
    checker = Mock()
    checker.require = AsyncMock(wraps=access.require)
    service = FilesService(uow, checker, Mock(), Mock())
    targets = AsyncMock()
    data = UploadCreateData(
        project, "a.txt", "text/plain", 5, "a" * 64, UploadTargetData(target, uuid4())
    )
    for existing, missing in (("document.write", permission), (permission, "document.write")):
        access.allow(project, principal.user_id, existing)
        with pytest.raises(PermissionDeniedError) as denied:
            await service.create_upload(principal, data, targets)
        assert denied.value.permission == missing
        access.remove(project, principal.user_id)
    targets.require.assert_not_awaited()
    uow.projects.lock_project.assert_not_awaited()
    access.allow(project, principal.user_id, "document.write", permission)
    checker.require.reset_mock()
    with pytest.raises(Missing):
        await service.create_upload(principal, data, targets)
    assert data.target is not None
    targets.require.assert_awaited_once_with(project, target, data.target.id)
    uow.projects.lock_project.assert_awaited_once_with(project)
    checker.require.assert_awaited_once_with(principal, project, "document.write")
