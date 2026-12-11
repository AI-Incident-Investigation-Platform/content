from dataclasses import dataclass, fields
from typing import Self


@dataclass(frozen=True)
class BaseDTO:
    @classmethod
    def from_orm(cls, model: object) -> Self:
        return cls(**{field.name: getattr(model, field.name) for field in fields(cls)})
