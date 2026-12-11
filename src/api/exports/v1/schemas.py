from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel


class ExportCreate(BaseModel):
    kind: Literal["investigation_report", "document"]
    target_id: UUID
    format: Literal["pdf"]


class ExportResponse(BaseModel):
    id: UUID
    kind: str
    target_id: UUID
    status: str
    file_id: UUID | None
    error: str | None
    created_at: datetime
    finished_at: datetime | None
