from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class DocumentVersionDTO(BaseDTO):
    document_id: UUID
    version: int
    title: str
    body: str
    author_id: UUID
    created_at: datetime
