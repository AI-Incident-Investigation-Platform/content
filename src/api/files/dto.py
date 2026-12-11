from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class UploadTargetData:
    type: str
    id: UUID


@dataclass(frozen=True)
class UploadCreateData:
    project_id: UUID
    file_name: str
    mime: str
    size: int
    sha256: str
    target: UploadTargetData | None = None


@dataclass(frozen=True)
class UploadData:
    id: UUID
    upload_url: str
    headers: dict[str, str]
    expires_at: datetime


@dataclass(frozen=True)
class DownloadData:
    url: str
    expires_at: datetime
