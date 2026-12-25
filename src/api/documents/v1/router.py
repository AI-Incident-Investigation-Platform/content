from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header, HTTPException, Response

from src.api.documents.dto import DocumentCreateData, DocumentData, DocumentPatchData
from src.api.documents.service import DocumentsService
from src.api.documents.v1.schemas import (
    DocumentCreate,
    DocumentKind,
    DocumentPageResponse,
    DocumentPatch,
    DocumentResponse,
    DocumentSummaryResponse,
    DocumentVersionResponse,
    DocumentVersionsResponse,
    ReferenceCheck,
    ReferenceResult,
    TargetType,
)
from src.api.security import CurrentUser, UserTargets
from src.core.user_auth import JwtUserAuthenticator

router = APIRouter(route_class=DishkaRoute)
internal_router = APIRouter(prefix="/internal/v1", route_class=DishkaRoute)


@internal_router.post("/projects/{project_id}/catalog/check-references")
async def check_references(
    project_id: UUID,
    data: ReferenceCheck,
    authenticator: FromDishka[JwtUserAuthenticator],
    service: FromDishka[DocumentsService],
    authorization: str | None = Header(default=None),
) -> ReferenceResult:
    principal = await authenticator.authenticate(authorization)
    referenced = await service.check_references(principal, project_id, data.id)
    return ReferenceResult(referenced=referenced)


@router.get("/projects/{project_id}/documents")
async def documents(
    project_id: UUID,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
    kind: DocumentKind | None = None,
    target_type: TargetType | None = None,
    target_id: UUID | None = None,
    cursor: UUID | None = None,
) -> DocumentPageResponse:
    if (target_type is None) != (target_id is None):
        raise HTTPException(422, "target_type and target_id must be supplied together")
    result = await service.list_documents(
        principal, project_id, kind, target_type, target_id, cursor
    )
    return DocumentPageResponse.model_validate(result, from_attributes=True)


@router.post("/projects/{project_id}/documents", status_code=201)
async def create_document(
    project_id: UUID,
    data: DocumentCreate,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[DocumentsService],
) -> DocumentResponse:
    result = await service.create_document(
        principal,
        project_id,
        DocumentCreateData(
            data.kind,
            data.title,
            data.body,
            tuple((link.target_type, link.target_id) for link in data.links),
        ),
        targets,
    )
    return _document_response(result)


@router.get("/documents/{document_id}")
async def document(
    document_id: UUID,
    response: Response,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
) -> DocumentResponse:
    result = await service.get_document(principal, document_id)
    response.headers["ETag"] = str(result.document.version)
    return _document_response(result)


@router.patch("/documents/{document_id}")
async def patch_document(
    document_id: UUID,
    data: DocumentPatch,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
    if_match: str | None = Header(default=None),
) -> DocumentResponse:
    if if_match is None:
        raise HTTPException(428, "If-Match required")
    try:
        expected = int(if_match.strip('"'))
    except ValueError as exc:
        raise HTTPException(422, "If-Match must be a version") from exc
    result = await service.patch_document(
        principal, document_id, expected, DocumentPatchData(data.title, data.body)
    )
    return _document_response(result)


@router.delete("/documents/{document_id}", status_code=204)
async def delete_document(
    document_id: UUID,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
) -> None:
    await service.delete_document(principal, document_id)


@router.get("/documents/{document_id}/versions")
async def versions(
    document_id: UUID,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
) -> DocumentVersionsResponse:
    result = await service.list_versions(principal, document_id)
    return DocumentVersionsResponse.model_validate(result, from_attributes=True)


@router.get("/documents/{document_id}/versions/{version}")
async def version(
    document_id: UUID,
    version: int,
    principal: CurrentUser,
    service: FromDishka[DocumentsService],
) -> DocumentVersionResponse | DocumentVersionsResponse:
    if not version:
        history = await service.list_versions(principal, document_id)
        return DocumentVersionsResponse.model_validate(history, from_attributes=True)
    result = await service.get_version(principal, document_id, version)
    return DocumentVersionResponse.model_validate(result, from_attributes=True)


@router.put("/documents/{document_id}/links/{target_type}/{target_id}", status_code=204)
async def link(
    document_id: UUID,
    target_type: str,
    target_id: UUID,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[DocumentsService],
) -> None:
    if target_type not in {"service", "incident"}:
        raise HTTPException(422, "invalid target type")
    await service.link(principal, document_id, target_type, target_id, targets)


@router.delete("/documents/{document_id}/links/{target_type}/{target_id}", status_code=204)
async def unlink(
    document_id: UUID,
    target_type: str,
    target_id: UUID,
    principal: CurrentUser,
    targets: UserTargets,
    service: FromDishka[DocumentsService],
) -> None:
    if target_type not in {"service", "incident"}:
        raise HTTPException(422, "invalid target type")
    await service.link(principal, document_id, target_type, target_id, targets, remove=True)


def _document_response(result: DocumentData) -> DocumentResponse:
    doc = result.document
    summary = DocumentSummaryResponse.model_validate(doc, from_attributes=True)
    return DocumentResponse.model_validate(
        {
            **summary.model_dump(),
            "body": result.body,
            "links": result.links,
            "created_by": doc.created_by,
            "created_at": doc.created_at,
        },
        from_attributes=True,
    )
