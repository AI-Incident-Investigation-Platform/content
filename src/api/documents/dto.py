from dataclasses import dataclass
from uuid import UUID

from src.core.db.dto.document import DocumentDTO
from src.core.db.dto.document_link import DocumentLinkDTO
from src.core.db.dto.document_version import DocumentVersionDTO


@dataclass(frozen=True)
class DocumentCreateData:
    kind: str
    title: str
    body: str
    links: tuple[tuple[str, UUID], ...]


@dataclass(frozen=True)
class DocumentPatchData:
    title: str | None
    body: str | None


@dataclass(frozen=True)
class DocumentData:
    document: DocumentDTO
    body: str
    links: tuple[DocumentLinkDTO, ...]


@dataclass(frozen=True)
class DocumentPageData:
    items: tuple[DocumentDTO, ...]
    next_cursor: str | None


@dataclass(frozen=True)
class DocumentVersionsData:
    items: tuple[DocumentVersionDTO, ...]
