from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class FileDTO(BaseDTO):
    id: UUID
    project_id: UUID
    key: str
    file_name: str
    mime: str
    size: int
    sha256: str
    status: str
    uploaded_by: UUID
    created_at: datetime
