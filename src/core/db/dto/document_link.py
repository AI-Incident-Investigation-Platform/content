from dataclasses import dataclass
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class DocumentLinkDTO(BaseDTO):
    target_type: str
    target_id: UUID
