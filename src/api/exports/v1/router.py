from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header

from src.api.exports.dto import ExportCreateData
from src.api.exports.service import ExportsService
from src.api.exports.v1.schemas import ExportCreate, ExportResponse
from src.api.security import CurrentUser

router = APIRouter(route_class=DishkaRoute)


@router.post("/projects/{project_id}/exports", status_code=202)
async def export(
    project_id: UUID,
    data: ExportCreate,
    principal: CurrentUser,
    service: FromDishka[ExportsService],
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=16, max_length=128)
    ] = None,
) -> ExportResponse:
    result = await service.create_export(
        principal, project_id, ExportCreateData(data.kind, data.target_id), idempotency_key
    )
    return ExportResponse.model_validate(result, from_attributes=True)


@router.get("/exports/{export_id}")
async def export_status(
    export_id: UUID,
    principal: CurrentUser,
    service: FromDishka[ExportsService],
) -> ExportResponse:
    result = await service.get_export(principal, export_id)
    return ExportResponse.model_validate(result, from_attributes=True)
