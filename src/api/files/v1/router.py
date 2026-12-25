from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, HTTPException

from src.api.files.dto import UploadCreateData, UploadTargetData
from src.api.files.service import FilesService
from src.api.files.v1.schemas import DownloadResponse, FileResponse, UploadCreate, UploadResponse
from src.api.security import CurrentUser, UserTargets

router = APIRouter(route_class=DishkaRoute)


@router.post("/uploads", status_code=201)
async def upload(
    data: UploadCreate,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[FilesService],
) -> UploadResponse:
    target = UploadTargetData(data.target.type, data.target.id) if data.target else None
    result = await service.create_upload(
        principal,
        UploadCreateData(
            data.project_id, data.file_name, data.mime, data.size, data.sha256, target
        ),
        targets,
    )
    return UploadResponse.model_validate(result, from_attributes=True)


@router.post("/uploads/{file_id}/complete")
async def complete(
    file_id: UUID,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[FilesService],
) -> FileResponse:
    result = await service.complete_upload(principal, file_id, targets)
    return FileResponse.model_validate(result, from_attributes=True)


@router.get("/files/{file_id}")
async def file_link(
    file_id: UUID,
    principal: CurrentUser,
    service: FromDishka[FilesService],
) -> DownloadResponse:
    result = await service.file_link(principal, file_id)
    return DownloadResponse.model_validate(result, from_attributes=True)


@router.delete("/files/{file_id}", status_code=204)
async def delete_file(
    file_id: UUID,
    principal: CurrentUser,
    service: FromDishka[FilesService],
) -> None:
    await service.delete_file(principal, file_id)


@router.put("/attachments/{target_type}/{target_id}/{file_id}", status_code=204)
async def attach(
    target_type: str,
    target_id: UUID,
    file_id: UUID,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[FilesService],
) -> None:
    if target_type not in {"incident", "review", "document"}:
        raise HTTPException(422, "invalid target type")
    await service.attachment(principal, target_type, target_id, file_id, targets)


@router.delete("/attachments/{target_type}/{target_id}/{file_id}", status_code=204)
async def detach(
    target_type: str,
    target_id: UUID,
    file_id: UUID,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[FilesService],
) -> None:
    if target_type not in {"incident", "review", "document"}:
        raise HTTPException(422, "invalid target type")
    await service.attachment(principal, target_type, target_id, file_id, targets, remove=True)
