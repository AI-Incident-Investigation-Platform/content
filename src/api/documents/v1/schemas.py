from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

DocumentKind = Literal["runbook", "postmortem", "note"]
TargetType = Literal["service", "incident"]


class ReferenceCheck(BaseModel, extra="forbid"):
    kind: Literal["service"]
    id: UUID


class ReferenceResult(BaseModel):
    referenced: bool


class DocumentLinkIn(BaseModel):
    target_type: TargetType
    target_id: UUID


class DocumentCreate(BaseModel):
    kind: DocumentKind
    title: str = Field(min_length=1, max_length=300)
    body: str = Field(max_length=1048576)
    links: list[DocumentLinkIn] = Field(default_factory=list)


class DocumentPatch(BaseModel):
    title: str | None = Field(default=None, min_length=1, max_length=300)
    body: str | None = Field(default=None, max_length=1048576)

    @model_validator(mode="after")
    def nonempty(self) -> DocumentPatch:
        if self.title is None and self.body is None:
            raise ValueError("title or body required")
        return self


class DocumentSummaryResponse(BaseModel):
    id: UUID
    project_id: UUID
    kind: str
    title: str
    version: int
    updated_by: UUID
    updated_at: datetime


class DocumentLinkResponse(BaseModel):
    target_type: str
    target_id: UUID


class DocumentResponse(DocumentSummaryResponse):
    body: str
    links: tuple[DocumentLinkResponse, ...]
    created_by: UUID
    created_at: datetime


class DocumentPageResponse(BaseModel):
    items: tuple[DocumentSummaryResponse, ...]
    next_cursor: str | None


class DocumentVersionResponse(BaseModel):
    document_id: UUID
    version: int
    title: str
    body: str
    author_id: UUID
    created_at: datetime


class DocumentVersionsResponse(BaseModel):
    items: tuple[DocumentVersionResponse, ...]
