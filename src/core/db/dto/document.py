from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class DocumentDTO(BaseDTO):
    id: UUID
    project_id: UUID
    kind: str
    title: str
    current_version: int
    created_by: UUID
    updated_by: UUID
    created_at: datetime
    updated_at: datetime

    @property
    def version(self) -> int:
        return self.current_version
