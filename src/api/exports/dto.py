from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class ExportCreateData:
    kind: str
    target_id: UUID
