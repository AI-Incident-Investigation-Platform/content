import hashlib
from uuid import UUID, uuid4

from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination
from pydantic import TypeAdapter

from src.api.exc.content import Conflict, Missing
from src.api.exports.dto import ExportCreateData
from src.core.db.dto.export import ExportDTO
from src.core.db.models import Export
from src.core.db.uow import UnitOfWork

_export_snapshot = TypeAdapter(ExportDTO)


class ExportsService:
    def __init__(self, uow: UnitOfWork, access: DragonflyAccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def create_export(
        self,
        principal: Principal,
        project_id: UUID,
        data: ExportCreateData,
        key: str | None = None,
    ) -> ExportDTO:
        await self._access.require(principal, project_id, "report.read")
        if await self.uow.projects.lock_project(project_id) is not None:
            raise Missing
        if key is not None:
            # Блокировка проекта сериализует проверку и вставку ключа до commit.
            digest = hashlib.sha256(f"{data.kind}:{data.target_id}:pdf".encode()).hexdigest()
            row = await self.uow.exports.creation_key(project_id, principal.user_id, key)
            if row is not None:
                if row.request_hash != digest or row.response is None:
                    raise Conflict("Idempotency-Key already used")
                result = _export_snapshot.validate_python(row.response)
                await self.uow.commit()
                return result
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
        if key is not None:
            await self.uow.flush()
            result = ExportDTO.from_orm(item)
            snapshot = _export_snapshot.dump_python(result, mode="json")
            self.uow.exports.remember_creation(item, key, digest, snapshot)
        await self.uow.commit()
        return result if key is not None else ExportDTO.from_orm(item)

    async def get_export(self, principal: Principal, export_id: UUID) -> ExportDTO:
        item = await self.uow.exports.get_export(export_id)
        if item is None or item.requested_by != principal.user_id:
            raise Missing
        project_id = item.project_id
        result = ExportDTO.from_orm(item)
        await self.uow.rollback()
        await self._access.require(principal, project_id, "report.read")
        return result
