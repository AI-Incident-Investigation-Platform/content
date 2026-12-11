from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class ExportDTO(BaseDTO):
    id: UUID
    kind: str
    target_id: UUID
    status: str
    file_id: UUID | None
    error: str | None
    created_at: datetime
    finished_at: datetime | None
