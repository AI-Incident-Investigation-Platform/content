from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class UploadTarget(BaseModel):
    type: Literal["incident", "review", "document"]
    id: UUID


class UploadCreate(BaseModel):
    project_id: UUID
    file_name: str = Field(min_length=1, max_length=255)
    mime: str = Field(min_length=1, max_length=128)
    size: int = Field(gt=0, le=26214400)
    sha256: str = Field(pattern=r"^[a-fA-F0-9]{64}$")
    target: UploadTarget | None = None

    @field_validator("mime")
    @classmethod
    def allowed_mime(cls, value: str) -> str:
        if value.startswith("image/") or value in {
            "application/pdf",
            "text/plain",
            "text/markdown",
        }:
            return value
        raise ValueError("unsupported mime")


class UploadResponse(BaseModel):
    id: UUID
    upload_url: str
    headers: dict[str, str]
    expires_at: datetime


class DownloadResponse(BaseModel):
    url: str
    expires_at: datetime


class FileResponse(BaseModel):
    id: UUID
    project_id: UUID
    file_name: str
    mime: str
    size: int
    sha256: str
    status: str
    uploaded_by: UUID
    created_at: datetime
