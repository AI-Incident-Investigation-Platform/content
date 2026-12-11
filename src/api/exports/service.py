from uuid import UUID, uuid4

from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.api.exc.content import Missing
from src.api.exports.dto import ExportCreateData
from src.core.db.dto.export import ExportDTO
from src.core.db.models import Export
from src.core.db.uow import UnitOfWork


class ExportsService:
    def __init__(self, uow: UnitOfWork, access: DragonflyAccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def create_export(
        self, principal: Principal, project_id: UUID, data: ExportCreateData
    ) -> ExportDTO:
        await self._access.require(principal, project_id, "report.read")
        if await self.uow.projects.lock_project(project_id) is not None:
            raise Missing
        if data.kind == "document":
            doc = await self.uow.documents.get_document(data.target_id)
            if doc is None or doc.project_id != project_id:
                raise Missing
        item = Export(
            id=uuid4(),
            project_id=project_id,
            requested_by=principal.user_id,
            kind=data.kind,
            target_id=data.target_id,
            status="queued",
        )
        self.uow.exports.add(item)
        await self.uow.enqueue(
            MessageV1.command(
                "pdf.render",
                "content",
                {
                    "export_id": str(item.id),
                    "kind": item.kind,
                    "target_id": str(item.target_id),
                },
                project_id=project_id,
                actor=Actor(kind="user", id=str(principal.user_id)),
            ),
            Destination.command("content", "pdf.render"),
        )
        await self.uow.commit()
        return ExportDTO.from_orm(item)

    async def get_export(self, principal: Principal, export_id: UUID) -> ExportDTO:
        item = await self.uow.exports.get_export(export_id)
        if item is None or item.requested_by != principal.user_id:
            raise Missing
        project_id = item.project_id
        result = ExportDTO.from_orm(item)
        await self.uow.rollback()
        await self._access.require(principal, project_id, "report.read")
        return result
