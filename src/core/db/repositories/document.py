from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import delete, literal, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.document_link import DocumentLinkDTO
from src.core.db.dto.document_version import DocumentVersionDTO
from src.core.db.models import (
    Attachment,
    AuditEvent,
    Document,
    DocumentLink,
    DocumentVersion,
)
from src.core.db.repositories.project_cleanup import ProjectCleanupRepository


class DocumentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.s = session

    async def get_document(self, document_id: UUID, *, lock: bool = False) -> Document | None:
        query = select(Document).where(
            Document.id == document_id, ProjectCleanupRepository.visible(Document.project_id)
        )
        return await self.s.scalar(query.with_for_update() if lock else query)

    async def project_id(self, document_id: UUID) -> UUID | None:
        return await self.s.scalar(
            select(Document.project_id).where(
                Document.id == document_id, ProjectCleanupRepository.visible(Document.project_id)
            )
        )

    async def current_document(self, document_id: UUID) -> tuple[Document, str] | None:
        result = await self.s.execute(
            select(Document, DocumentVersion.body)
            .join(DocumentVersion)
            .where(
                Document.id == document_id,
                DocumentVersion.version == Document.current_version,
                ProjectCleanupRepository.visible(Document.project_id),
            )
        )
        row = result.one_or_none()
        return (row[0], row[1]) if row is not None else None

    async def get_version(self, document_id: UUID, version: int) -> DocumentVersion | None:
        if not 1 <= version < 2**31:
            return None
        return await self.s.get(DocumentVersion, (document_id, version))

    async def list_versions(self, document_id: UUID) -> tuple[DocumentVersionDTO, ...]:
        rows = await self.s.execute(
            select(DocumentVersion.__table__)
            .where(DocumentVersion.document_id == document_id)
            .order_by(DocumentVersion.version.desc())
        )
        return tuple(DocumentVersionDTO.from_orm(row) for row in rows)

    async def list_links(self, document_id: UUID) -> tuple[DocumentLinkDTO, ...]:
        rows = await self.s.execute(
            select(DocumentLink.target_type, DocumentLink.target_id).where(
                DocumentLink.document_id == document_id
            )
        )
        return tuple(DocumentLinkDTO.from_orm(row) for row in rows)

    async def references_service(self, project_id: UUID, service_id: UUID) -> bool:
        linked = (
            select(Document.id)
            .join(DocumentLink)
            .where(
                Document.project_id == project_id,
                DocumentLink.target_type == "service",
                DocumentLink.target_id == service_id,
            )
            .exists()
        )
        return (await self.s.execute(select(linked))).scalar_one()

    async def list_documents(
        self,
        project_id: UUID,
        kind: str | None,
        target_type: str | None,
        target_id: UUID | None,
        cursor: UUID | None,
    ) -> list[Document]:
        query = select(Document).where(
            Document.project_id == project_id, ProjectCleanupRepository.visible(Document.project_id)
        )
        if kind:
            query = query.where(Document.kind == kind)
        if target_type and target_id:
            query = query.join(DocumentLink).where(
                DocumentLink.target_type == target_type, DocumentLink.target_id == target_id
            )
        if cursor:
            query = query.where(Document.id > cursor)
        return list((await self.s.scalars(query.order_by(Document.id).limit(51))).all())

    async def create_document(
        self,
        project_id: UUID,
        actor: UUID,
        kind: str,
        title: str,
        body: str,
        links: list[tuple[str, UUID]],
    ) -> Document:
        doc = Document(
            id=uuid4(),
            project_id=project_id,
            kind=kind,
            title=title,
            current_version=1,
            created_by=actor,
            updated_by=actor,
        )
        self.s.add(doc)
        self.s.add(
            DocumentVersion(document_id=doc.id, version=1, title=title, body=body, author_id=actor)
        )
        for target_type, target_id in links:
            self.s.add(
                DocumentLink(document_id=doc.id, target_type=target_type, target_id=target_id)
            )
        await self.s.flush()
        return doc

    async def patch_document(
        self, doc: Document, expected: int, actor: UUID, title: str | None, body: str | None
    ) -> DocumentVersion | None:
        if not 1 <= expected < 2**31:
            return None
        # UPDATE FROM проверяет и номер, и наличие исходной версии одним запросом.
        result = await self.s.execute(
            update(Document)
            .where(
                Document.id == doc.id,
                Document.current_version == expected,
                DocumentVersion.document_id == Document.id,
                DocumentVersion.version == expected,
            )
            .values(
                title=title or doc.title,
                current_version=expected + 1,
                updated_by=actor,
                updated_at=datetime.now(UTC),
            )
            .returning(Document, DocumentVersion.body if body is None else literal(None))
            .execution_options(populate_existing=True, synchronize_session=False)
        )
        row = result.one_or_none()
        if row is None:
            return None
        version = DocumentVersion(
            document_id=doc.id,
            version=expected + 1,
            title=doc.title,
            body=body if body is not None else row[1],
            author_id=actor,
        )
        self.s.add(version)
        await self.s.flush()
        return version

    async def delete_document(self, doc: Document, actor: UUID) -> None:
        self.s.add(
            AuditEvent(
                project_id=doc.project_id,
                actor_id=actor,
                action="document.deleted",
                resource_id=doc.id,
                data={"version": doc.current_version},
            )
        )
        await self.s.execute(
            delete(Attachment).where(
                Attachment.target_type == "document", Attachment.target_id == doc.id
            )
        )
        await self.s.delete(doc)

    async def add_link(self, doc_id: UUID, target_type: str, target_id: UUID) -> bool:
        result = await self.s.execute(
            insert(DocumentLink)
            .values(document_id=doc_id, target_type=target_type, target_id=target_id)
            .on_conflict_do_nothing()
        )
        return getattr(result, "rowcount", 0) == 1

    async def remove_link(self, doc_id: UUID, target_type: str, target_id: UUID) -> bool:
        result = await self.s.execute(
            delete(DocumentLink).where(
                DocumentLink.document_id == doc_id,
                DocumentLink.target_type == target_type,
                DocumentLink.target_id == target_id,
            )
        )
        return getattr(result, "rowcount", 0) == 1
