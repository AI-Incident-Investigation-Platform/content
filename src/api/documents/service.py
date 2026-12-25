from uuid import UUID

from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError

from src.api.documents.dto import (
    DocumentCreateData,
    DocumentData,
    DocumentPageData,
    DocumentPatchData,
    DocumentVersionsData,
)
from src.api.exc.content import Missing, Stale
from src.core.db.dto.document import DocumentDTO
from src.core.db.dto.document_link import DocumentLinkDTO
from src.core.db.dto.document_version import DocumentVersionDTO
from src.core.db.models import Document
from src.core.db.uow import UnitOfWork
from src.core.messaging.service import ContentEvents
from src.core.targets.client import TargetClient


class DocumentsService:
    def __init__(
        self, uow: UnitOfWork, access: DragonflyAccessChecker, events: ContentEvents
    ) -> None:
        self.uow = uow
        self._access = access
        self._events = events

    async def create_document(
        self,
        principal: Principal,
        project_id: UUID,
        data: DocumentCreateData,
        targets: TargetClient,
    ) -> DocumentData:
        await self._access.require(principal, project_id, "document.write")
        links = list(dict.fromkeys(data.links))
        await self._prepare_link_write(project_id, links, targets)
        doc = await self.uow.documents.create_document(
            project_id, principal.user_id, data.kind, data.title, data.body, links
        )
        await self._event("document.created", principal, doc)
        result = await self._document_data(doc, data.body)
        await self.uow.commit()
        return result

    async def get_document(self, principal: Principal, document_id: UUID) -> DocumentData:
        await self._authorize(principal, document_id, "project.read")
        current = await self.uow.documents.current_document(document_id)
        if current is None:
            raise Missing
        return await self._document_data(*current)

    async def list_documents(
        self,
        principal: Principal,
        project_id: UUID,
        kind: str | None,
        target_type: str | None,
        target_id: UUID | None,
        cursor: UUID | None,
    ) -> DocumentPageData:
        await self._access.require(principal, project_id, "project.read")
        docs = await self.uow.documents.list_documents(
            project_id, kind, target_type, target_id, cursor
        )
        return DocumentPageData(
            items=tuple(DocumentDTO.from_orm(doc) for doc in docs[:50]),
            next_cursor=str(docs[49].id) if len(docs) > 50 else None,
        )

    async def patch_document(
        self, principal: Principal, document_id: UUID, expected: int, data: DocumentPatchData
    ) -> DocumentData:
        await self._authorize(principal, document_id, "document.write")
        doc = await self._get_document(document_id)
        version = await self.uow.documents.patch_document(
            doc, expected, principal.user_id, data.title, data.body
        )
        if version is None:
            raise Stale
        await self._event("document.changed", principal, doc)
        result = await self._document_data(doc, version.body)
        await self.uow.commit()
        return result

    async def delete_document(self, principal: Principal, document_id: UUID) -> None:
        await self._authorize(principal, document_id, "document.write")
        doc = await self._get_document(document_id, lock=True)
        await self._event("document.deleted", principal, doc)
        await self.uow.documents.delete_document(doc, principal.user_id)
        await self.uow.commit()

    async def list_versions(self, principal: Principal, document_id: UUID) -> DocumentVersionsData:
        await self._authorize(principal, document_id, "project.read")
        await self._get_document(document_id)
        rows = await self.uow.documents.list_versions(document_id)
        return DocumentVersionsData(tuple(DocumentVersionDTO.from_orm(row) for row in rows))

    async def get_version(
        self, principal: Principal, document_id: UUID, version: int
    ) -> DocumentVersionDTO:
        await self._authorize(principal, document_id, "project.read")
        await self._get_document(document_id)
        row = await self.uow.documents.get_version(document_id, version)
        if row is None:
            raise Missing
        return DocumentVersionDTO.from_orm(row)

    async def link(
        self,
        principal: Principal,
        document_id: UUID,
        target_type: str,
        target_id: UUID,
        targets: TargetClient,
        remove: bool = False,
    ) -> None:
        project_id = await self._authorize(principal, document_id, "document.write")
        if not remove:
            await self._prepare_link_write(project_id, [(target_type, target_id)], targets)
        doc = await self._get_document(document_id, lock=True)
        if remove:
            changed = await self.uow.documents.remove_link(document_id, target_type, target_id)
        else:
            changed = await self.uow.documents.add_link(document_id, target_type, target_id)
        if not changed:
            return
        if not await self.uow.documents.patch_document(
            doc, doc.current_version, principal.user_id, None, None
        ):
            raise Stale
        await self._event("document.changed", principal, doc)
        await self.uow.commit()

    async def check_references(
        self, principal: Principal, project_id: UUID, service_id: UUID
    ) -> bool:
        await self._access.require(principal, project_id, "project.manage")
        await self.uow.catalog_guards.advance(project_id, "service", service_id)
        referenced = await self.uow.documents.references_service(project_id, service_id)
        await self.uow.commit()
        return referenced

    async def _prepare_link_write(
        self, project_id: UUID, links: list[tuple[str, UUID]], targets: TargetClient
    ) -> None:
        ids = [target_id for kind, target_id in links if kind == "service"]
        if ids:
            snapshot = await self.uow.catalog_guards.snapshot(project_id, "service", ids)
            await self.uow.commit()
            for start in range(0, len(ids), 100):
                await targets.require_services(project_id, ids[start : start + 100])
        for kind, target_id in links:
            if kind != "service":
                await targets.require(project_id, kind, target_id)
        if ids and not await self.uow.catalog_guards.unchanged(project_id, "service", snapshot):
            raise DependencyUnavailableError("projects")
        if await self.uow.projects.lock_project(project_id) is not None:
            raise Missing

    async def _authorize(self, principal: Principal, document_id: UUID, permission: str) -> UUID:
        project_id = await self.uow.documents.project_id(document_id)
        if project_id is None:
            raise Missing
        await self.uow.rollback()
        await self._access.require(principal, project_id, permission)
        return project_id

    async def _get_document(self, document_id: UUID, *, lock: bool = False) -> Document:
        doc = await self.uow.documents.get_document(document_id, lock=lock)
        if doc is None:
            raise Missing
        return doc

    async def _event(self, kind: str, principal: Principal, doc: Document) -> None:
        await self._events.publish(
            kind,
            doc.project_id,
            principal.user_id,
            {
                "document_id": str(doc.id),
                "kind": doc.kind,
                "title": doc.title,
                "version": doc.current_version,
            },
            doc.id,
            doc.current_version,
        )

    async def _document_data(self, doc: Document, body: str) -> DocumentData:
        links = await self.uow.documents.list_links(doc.id)
        return DocumentData(
            document=DocumentDTO.from_orm(doc),
            body=body,
            links=tuple(DocumentLinkDTO.from_orm(link) for link in links),
        )
